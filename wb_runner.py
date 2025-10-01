# repricers/wb_runner.py
# -*- coding: utf-8 -*-
from __future__ import annotations
import asyncio
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Optional, Tuple
from typing import Dict

from aiogram import Bot
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import joinedload

from services.wb_rate_limiter import WBApiRateLimiter
from ozon_parser.ozon_logging import \
    get_market_user_logger  # out/<uid>/wb_runner.log :contentReference[oaicite:2]{index=2}


from parsers.wb_ingest_db import fetch_price_from_wb, fetch_sale_product, calculate_spp as calc_spp
from parsers.com03 import update_wb_price

from db import get_db, Products, Settings, Price, Categories, User  # ORM
from services.wb_rate_limiter import WBApiRateLimiter

from repricers.wb_strategies import (
    SettingsView,
    PricesView,
    compute_price_details,
    get_target_product,
    _competitive_cap_value,
)

from repricers.ctrl_helper import (
    ControlState,
    next_price_adaptive,
    expected_product as ctrl_expected_product,
    is_strategy_done,
)

from repricers.ctrl_helper import record_tick

log = logging.getLogger("wb")

# ─── Конфиг с fallback значениями ─────────────────────────────────────
try:
    from config import WB_API_PAUSE_SECONDS as API_PAUSE
except Exception:
    API_PAUSE = 0.6

# === Порог срыва SPP в п.п. (работаем только по дельте) ===
try:
    from config import EDGE_DROP_PP  # на сколько п.п. должен упасть SPP, чтобы считать «срывом»
except Exception:
    EDGE_DROP_PP = 5

try:
    from config import WB_VERIFY_SLEEP
except Exception:
    WB_VERIFY_SLEEP = 6.5  # Пауза между проверками после POST (сек)

try:
    from config import WB_VERIFY_ATTEMPTS
except Exception:
    WB_VERIFY_ATTEMPTS = 5  # Сколько раз переустанавливаем, если WB «уплыл»

# === Retest/Verify settings (overridable via config.py) ===
try:
    from config import WB_PRODUCT_UNCHANGED_RETRIES  # сколько раз подряд ждём неизменный product, не сжигая основную попытку
except Exception:
    WB_PRODUCT_UNCHANGED_RETRIES = 2

try:
    from config import WB_TOLERANCE_RUB
except Exception:
    WB_TOLERANCE_RUB = 10.0

# ─── Логирование ─────────────────────────────────────────────────────

_LG_MODULE = logging.getLogger("wb")  # агрегирующий «wb.log» (см. logging_setup) :contentReference[oaicite:4]{index=4}
_LG_USER_KIND = "runner"  # out/<uid>/wb_runner.log


# >>> PATCH: helper to decide if target is hit (BEGIN)
def _hit_target(strategy: str, product_value: float, target_value: float, tol: float) -> bool:
    """
    min_price*: цель достигнута, когда наш product <= target (+ гистерезис tol).
    rrc и прочие: попадание в коридор ±tol.
    """
    try:
        if strategy and strategy.startswith("min_price"):
            return float(product_value) <= float(target_value) + float(tol)
        return abs(float(product_value) - float(target_value)) <= float(tol)
    except Exception:
        return False
# <<< PATCH: helper to decide if target is hit (END)

# ──────Хелпер для получения токена из БД ─────────────────────────────
async def _get_wb_auth(session: AsyncSession, user_id: int) -> str | None:
    """Возвращает WB Authorization из users.authorization по telegram_id."""
    res = await session.execute(
        select(User.authorization).where(User.telegram_id == user_id)
    )
    auth = res.scalar_one_or_none()
    return auth.strip() if auth else None


# ──────────────────────────────────────────────────────────────────────
async def _push_buyer_price_for_category(user_id: int, category_id: int) -> tuple[int, int]:
    """
    Отправляет в  API price из settings.wb_buyer_price для всех SKU пользователя в категории.
    Возвращает (успешно_отправлено, всего_товаров).
    """
    ok, total = 0, 0
    limiter = WBApiRateLimiter()
    async for session in get_db():
        q = await session.execute(
            select(Products)
            .options(joinedload(Products.settings))
            .where(Products.user_id == user_id, Products.id_category == category_id)
        )
        items = q.unique().scalars().all()

        total = len(items)
        for it in items:
            s = it.settings[0] if it.settings else None
            if not s or s.wb_buyer_price is None:
                continue
            # защита min-лимитом
            price_to_send = int(max(int(s.limit_rub or 0), int(s.wb_buyer_price)))
            await limiter.wait()
            try:
                await update_wb_price(it.nmID, price_to_send)
                ok += 1
            except Exception:
                pass
    return ok, total


# запуск основного раннера из UI/сервисов
async def _kick_runner(user_id: int, category_id: int, bot: Bot) -> int:
    """Запускает WB-раннер по категории (в фоне). Возвращает кол-во запущенных задач (0/1)."""
    async for session in get_db():
        # запускаем без await, чтобы UI не зависал
        import asyncio
        asyncio.create_task(run_category(session, bot, user_id=user_id, category_id=category_id))
        return 1
    return 0


async def _apply_after_set(payload: str, user_id: int, category_id: int, bot: Bot) -> str:
    """
    После записи стратегии:
      - если wb_buyer_price_fixed / wb_buyer_price → сразу пушим цены,
      - иначе → запускаем раннер.
    Возвращает строку-результат для UI.
    """
    if payload in {"wb_buyer_price_fixed", "wb_buyer_price"}:
        ok, total = await _push_buyer_price_for_category(user_id, category_id)
        return f"Цены отправлены в WB API: {ok}/{total}"
    else:
        started = await _kick_runner(user_id, category_id, bot)
        return f"Репрайсер запущен: {started}"


# ─── Логирование ─────────────────────────────────────────────────────
def _ensure_module_file_logger(path: str = "repricers/wb_runner.log"):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    if not any(isinstance(h, RotatingFileHandler) and getattr(h, "_wb_runner", False) for h in _LG_MODULE.handlers):
        h = RotatingFileHandler(path, maxBytes=5 * 1024 * 1024, backupCount=10, encoding="utf-8")
        h.setLevel(logging.DEBUG)
        h.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] wb — %(message)s"))
        h._wb_runner = True
        _LG_MODULE.addHandler(h)


class _OnlyDataLines(logging.Filter):
    """В консоль пропускаем только «данные»: примеры из ТЗ."""
    MARKERS = ("🔄 Обрабатываем товар", "✅ Получено:", "📦 Результаты обработки товара",
               "📡 Отправляем", "✅ Цена", "пауза", "Перепроверка", "🔸 Новая рассчитанная цена", "❌ В sizes[0].price")

    def filter(self, record: logging.LogRecord) -> bool:
        msg = str(record.getMessage())
        return any(m in msg for m in self.MARKERS)


def enable_console_data_logging():
    """Локальный консольный хэндлер для wb-логгера, минуя общий фильтр."""
    if not any(isinstance(h, logging.StreamHandler) and getattr(h, "_wb_console", False) for h in _LG_MODULE.handlers):
        sh = logging.StreamHandler()
        sh._wb_console = True
        sh.setLevel(logging.INFO)
        sh.addFilter(_OnlyDataLines())
        sh.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] wb — %(message)s"))
        _LG_MODULE.addHandler(sh)


# ─── DB helpers ───────────────────────────────────────────────────────
async def _load_category_discounts(session: AsyncSession, cat_id: int) -> Tuple[float, float, float]:
    row = (await session.execute(
        select(Categories.cat_discount_rub_1, Categories.cat_discount_rub_2, Categories.cat_discount_rub_3)
        .where(Categories.id == cat_id).limit(1)
    )).one_or_none()
    if not row:
        return (0.0, 0.0, 0.0)
    d1, d2, d3 = row
    return (float(d1 or 0.0), float(d2 or 0.0), float(d3 or 0.0))


def _pack_settings(s: Settings) -> SettingsView:
    return SettingsView(
        rrc=float(s.rrc or 0),
        discount=float(s.discount or 0),
        limit_rub=int(s.limit_rub or 0),
        wb_buyer_price=(None if s.wb_buyer_price is None else float(s.wb_buyer_price)),
        wb_buyer_product=(None if getattr(s, "wb_buyer_product", None) is None else float(s.wb_buyer_product)),
        competitive_price=(None if getattr(s, "competitive_price", None) is None else float(s.competitive_price)),
        discount_rub_1=(None if getattr(s, "discount_rub_1", None) is None else float(s.discount_rub_1)),
        discount_rub_2=(None if getattr(s, "discount_rub_2", None) is None else float(s.discount_rub_2)),
        discount_rub_3=(None if getattr(s, "discount_rub_3", None) is None else float(s.discount_rub_3)),

    )


def _pack_prices(p: Price) -> PricesView:
    return PricesView(
        product_id=int(p.product_id),
        product=float(p.product),
        aver_product=(None if p.aver_product is None else float(p.aver_product)),
        competitor_product_1=p.competitor_product_1,
        competitor_product_2=p.competitor_product_2,
        competitor_product_3=p.competitor_product_3,
        competitor_product_4=p.competitor_product_4,
        competitor_product_5=p.competitor_product_5,
    )


def _limit_suffix(final_price: int, limit_rub: int, discount_pct: float, competitive_price: Optional[float]) -> str:
    tags = []
    if final_price == int(limit_rub):
        tags.append(f"limit={limit_rub}")
    cap = _competitive_cap_value(discount_pct, competitive_price) if '_competitive_cap_value' in globals() else None
    if cap is not None and final_price == cap:
        tags.append(f"comp_cap={cap}")
    return f" ({'; '.join(tags)})" if tags else ""


# ─── CompetitivePrice guard (price - %discount < competitive_price) ───
def _clamp_under_competitive(price_now: int, discount_pct: float, competitive_price: float) -> int:
    """
    WB-правило: (price - %discount) < competitive_price.
    → price < competitive_price / (1 - discount)
    Возвращаем максимально допустимую price, но не выше текущей.
    """
    if competitive_price is None:
        return price_now
    limit = (float(competitive_price) - 0.01) / max(1e-9, (1 - float(discount_pct) / 100.0))
    max_ok = int(limit)  # отсечём вверх — чтобы <, а не ≥
    return min(price_now, max_ok)


# ─── Основной раннер ──────────────────────────────────────────────────
async def run_category(
        session: AsyncSession,
        bot: Bot,
        user_id: int,
        category_id: int,
        verify_attempts: int = WB_VERIFY_ATTEMPTS,
        verify_sleep: float = WB_VERIFY_SLEEP,
):
    _ensure_module_file_logger()
    enable_console_data_logging()
    control_states: Dict[int, ControlState] = {}

    per_user = get_market_user_logger("wb", _LG_USER_KIND, user_id)

    # --- Маркеры для логов SPP (без изменений модели ControlState) ---
    last_good_price: Optional[int] = None
    last_good_spp: Optional[int] = None
    break_price: Optional[int] = None
    break_spp: Optional[int] = None

    # лимитер WB API (глобальные правила 10 rps с интервалом 600ms / всплеск 5)
    limiter = WBApiRateLimiter()

    # ---- выборка товаров категории пользователя
    result = await session.execute(
        select(Products)
        .options(
            joinedload(Products.prices),
            joinedload(Products.settings),
            joinedload(Products.user),
        )
        .where(Products.user_id == user_id, Products.id_category == category_id)
    )
    products = result.unique().scalars().all()

    # скидки уровня категории (если есть, используем внутри рассчёта)
    cat_discounts = await _load_category_discounts(session, category_id)

    if not products:
        _LG_MODULE.info(f"wb — пусто: user={user_id} category={category_id}")
        return

    for item in products:
        nmID = item.nmID

        
        per_user.info(
            f"🔄 Обрабатываем товар: {nmID}, стратегия: {item.strategy or (item.user.strategy if item.user else 'rrc')}")
        _LG_MODULE.info(
            f"🔄 Обрабатываем товар: {nmID}, стратегия: {item.strategy or (item.user.strategy if item.user else 'rrc')}")

        # must-have сущности
        if not item.settings or not item.prices:
            _LG_MODULE.info(f"⏭️ Пропуск {nmID}: нет settings/prices")
            continue
        s: Settings = item.settings[0]
        p: Price = item.prices[0]
        strategy = item.strategy or (item.user.strategy if item.user else "rrc")

        # Authorization у пользователя (валидация наличия ключа)
        auth = await _get_wb_auth(session, item.user_id)
        if not auth:
            _LG_MODULE.error(f"❌ Пропуск {nmID}: у user_id={item.user_id} нет WB Authorization")
            continue

        # 1) текущее WB price/discount (приватный API)
        await limiter.wait()
        price_now, discount_now = await fetch_price_from_wb(session, nmID, auth)
        if price_now is None or discount_now is None:
            _LG_MODULE.error(f"❌ Не удалось получить price/discount для {nmID}")
            continue
        _LG_MODULE.info(f"✅ Получено: price={price_now}, discount={discount_now} для {nmID}")

        # 2) product и конкуренты (публичный API)
        await limiter.wait()
        product_now, name, supplier, comp_prices, comp_names, comp_suppliers = await fetch_sale_product(
            session,
            nmID,
            [
                item.competitor_nmID_1,
                item.competitor_nmID_2,
                item.competitor_nmID_3,
                item.competitor_nmID_4,
                item.competitor_nmID_5,
            ],
        )
        if product_now is None:
            _LG_MODULE.error(
                f"❌ В sizes[0].price нет ключа 'product' для {nmID}: None Пропуск отсутствует product_price"
            )
            continue
        _LG_MODULE.info(f"✅ Получено: product={product_now}, name={name}, supplier={supplier}")

        # 3) измеренный SPP
        spp = calc_spp(product_now, price_now, discount_now)

        _LG_MODULE.info(
            f"📊 Новый SPP для {nmID}: {int(spp)}% (price={price_now}, product={product_now}, discount={discount_now}%)"
        )

        # view-объекты
        sv = _pack_settings(s)
        pv = _pack_prices(p)
        pv.product = float(product_now)
        ok = False

        comp_min = min([c for c in (comp_prices or []) if c is not None], default=None)
        pv.comp_min = comp_min

        # 4) целевая price (детально: calc и final)
        calc_price, final_price, meta = compute_price_details(
            strategy, sv, pv, int(spp), category_discounts=cat_discounts
        )

        suffix = _limit_suffix(final_price, sv.limit_rub, sv.discount, sv.competitive_price)
        _LG_MODULE.info(
            "📦 %s: price=%s, product=%s, SPP=%s%%, strat=%s, rrc: rrc=%s, min_comp=%s, limit=%s, wb_buyer_product=%s, calc_price=%s → final=%s%s",
            item.nmID, price_now, product_now, spp, strategy,
            sv.rrc,
            (comp_min if comp_min is not None else "—"),
            sv.limit_rub,
            (sv.wb_buyer_product if sv.wb_buyer_product is not None else "—"),
            calc_price, final_price, suffix
        )


        # >>> PATCH: limit-first fast path + strategy-aware pre-POST exit (BEGIN)
        # 0) Если расчёт упёрся в лимит — работаем по «быстрому пути»
        if meta.get("limit_hit") and int(final_price) == int(sv.limit_rub):
            if int(price_now) == int(final_price):
                _LG_MODULE.info(
                    "⚠️ Цена уже на лимите: price_now=%s = limit=%s — отправка/проверки не требуются.",
                    price_now, sv.limit_rub
                )
                continue  # следующий SKU
            else:
                _LG_MODULE.info(
                    "🏁 Рассчитана цена по лимиту (%s). Отправляем и без ретеста переходим дальше.",
                    sv.limit_rub
                )
                await limiter.wait()
                await update_wb_price(item.nmID, int(final_price))
                continue  # следующий SKU

        # 1) Ранний выход ДО POST по стратегии/таргету продукта
        try:
            target_product_now = get_target_product(strategy, sv, pv)
            if target_product_now is not None and product_now is not None:
                if _hit_target(strategy, float(product_now), float(target_product_now), float(WB_TOLERANCE_RUB)):
                    _LG_MODULE.info(
                        "🛑 Уже в цели: наш product=%.2f vs target=%.2f (tol=±%.1f ₽) — отправка не требуется.",
                        float(product_now), float(target_product_now), float(WB_TOLERANCE_RUB)
                    )
                    continue  # к следующему артикулу
        except Exception as _e:
            _LG_MODULE.debug(f"pre-POST target check skipped: {_e}")
        # <<< PATCH: limit-first fast path + strategy-aware pre-POST exit (END)

        if int(final_price) == int(calc_price) and not meta.get("limit_hit"):
            _LG_MODULE.info("🎯 Цель стратегии достигнута на расчёте: calc=%s, final=%s.", calc_price, final_price)

        # 5) POST (+жёсткий выход по лимиту, без ретестов)
        if int(final_price) != int(price_now):
            # если именно лимит — отправляем и сразу к следующему SKU
            if meta.get("limit_hit") and int(final_price) == int(sv.limit_rub):
                _LG_MODULE.info(
                    "📡 Отправляем price=%s (limit=%s) и пропускаем ретест — ниже не уйдём.",
                    final_price, sv.limit_rub
                )
                await limiter.wait()
                await update_wb_price(item.nmID, int(final_price))
                continue  # следующий SKU

            ok = False
            _LG_MODULE.info(f"📡 Отправляем новый price={final_price} для товара {item.nmID} в WB API...")
            await limiter.wait()
            await update_wb_price(item.nmID, int(final_price))

            # стартовые значения для ретеста
            prev_product = float(product_now)
            changed_attempts_max = int(verify_attempts) if verify_attempts is not None else int(WB_VERIFY_ATTEMPTS)
            unchanged_max = int(WB_PRODUCT_UNCHANGED_RETRIES)
            sleep_s = float(verify_sleep) if verify_sleep is not None else float(WB_VERIFY_SLEEP)

            # память контроллера (общая на запуск)
            state = control_states.get(nmID)
            if state is None:
                state = ControlState()
                control_states[nmID] = state

            # РЕТЕСТ: ждём реальный product и двигаемся к цели адаптивно
            # Трекинг «последней цены для прошлого SPP» (нужен для точного лога good_price)
            if not hasattr(state, "last_price_for_spp"):
                state.last_price_for_spp = int(price_now)  # цена, при которой считался прошлый spp
                state.last_spp = int(spp)
### ----------------------------------------
            changed_attempt = 0 #
            while changed_attempt < changed_attempts_max: #
                # 1) сначала терпеливо ждём изменения product, не сжигая основную попытку
                unchanged_try = 0 #
                product2 = None #
                comp_prices2 = None #

                while unchanged_try < unchanged_max:
                    _LG_MODULE.info(f"пауза {sleep_s}")
                    await asyncio.sleep(sleep_s)

                    # заново читаем карточку и конкурентов
                    p2, name2, supplier2, c_prices2, c_names2, c_supp2 = await fetch_sale_product(
                        session,
                        nmID,
                        [
                            item.competitor_nmID_1,
                            item.competitor_nmID_2,
                            item.competitor_nmID_3,
                            item.competitor_nmID_4,
                            item.competitor_nmID_5,
                        ],
                    )
                    product2 = p2
                    comp_prices2 = c_prices2

                    if float(product2 or 0) == float(prev_product or 0):
                        unchanged_try += 1
                        if unchanged_try >= unchanged_max:
                            _LG_MODULE.info(
                                "⛔ Ретест: product не изменился в течение %s повторов ожидания — считаем основную попытку израсходованной.",
                                unchanged_max
                            )
                            break
                        else:
                            _LG_MODULE.info(
                                "⏳ product не изменился после POST — повтор запроса без пересчёта (%s/%s).",
                                unchanged_try, unchanged_max
                            )
                            continue
                    else:
                        # есть новое значение product — переходим к перерасчёту
                        break

                changed_attempt += 1
                is_last_changed_attempt = (changed_attempt >= changed_attempts_max)

                # 2) пересчитали SPP и целевую цену на основе НОВОГО product
                spp2 = calc_spp(product2, final_price, sv.discount)

                # рассчитываем актуальный минимум конкурента по свежему списку comp_prices2
                comp_min_now = None
                if comp_prices2:
                    comp_min_now = min([c for c in comp_prices2 if c is not None], default=None)

                _LG_MODULE.info(
                    f"Retest {nmID} : price: {final_price}, РРЦ: {sv.rrc}, product: {product2}, SPP: {spp2}%, "
                    f"{strategy}, минимальная цена конкурента: {comp_min_now if comp_min_now is not None else '—'}, "
                    f"limit: {sv.limit_rub}, wb_buyer_product: {sv.wb_buyer_product}"
                ) # это место конца ретест-цикла? Здесь нужен if ok continue ?



            # --- захват «цены-срыва» (edge_bad_price): переход с нормального SPP к очень малому ---
            if not hasattr(state, "edge_bad_price"):
                setattr(state, "edge_bad_price", None)

            try:
                drop_pp = int(spp) - int(spp2)  # насколько упал SPP на этом шаге

                if state.edge_bad_price is None and drop_pp >= int(EDGE_DROP_PP):
                    # цена-срыв = текущая final_price, «последняя хорошая» = цена и SPP прошлого шага
                    state.edge_bad_price = int(final_price)
                    state.last_good_price = int(getattr(state, "last_price_for_spp", final_price))
                    state.last_good_spp = int(getattr(state, "last_spp", spp))

                    _LG_MODULE.info(
                        "📍 Срыв SPP: good_price=%s (SPP≈%s%%) → bad_price=%s (SPP≈%s%%), падение на %s п.п.",
                        state.last_good_price, state.last_good_spp, state.edge_bad_price, int(spp2), drop_pp
                    )
            except Exception as _e:

                _LG_MODULE.debug(f"edge_bad_price capture skipped: {_e}")

            # >>> PATCH: use _hit_target() in universal early-exit (BEGIN)
            # --- Универсальный ранний выход по целевому product стратегии ---
            try:
                pv2 = _pack_prices(p)
                pv2.product = float(product2)
                pv2.comp_min = min([c for c in (comp_prices2 or []) if c is not None], default=None)

                product_target = get_target_product(strategy, sv, pv2)
                if product_target is not None and product2 is not None:
                    if _hit_target(strategy, float(product2), float(product_target), float(WB_TOLERANCE_RUB)):
                        _LG_MODULE.info(
                            "🛑 Достигнут целевой product стратегии: наш product=%.2f vs target=%.2f (tol=±%.1f ₽) — останавливаемся.",
                            float(product2), float(product_target), float(WB_TOLERANCE_RUB)
                        )
                        ok = True
                        break
            except Exception as _e:
                _LG_MODULE.debug(f"target-product early-exit check skipped: {_e}")
            # <<< PATCH: use _hit_target() in universal early-exit (END)

            # >>> PATCH: correct min-competitor exit condition (BEGIN)
            # --- ранний выход: наш product уже не выше минимального конкурента ---
            try:
                comp_min_now = None
                if comp_prices2:
                    comp_min_now = min([c for c in comp_prices2 if c is not None], default=None)
                if comp_min_now is not None and product2 is not None:
                    # для min_price-стратегий достаточно быть НЕ ВЫШЕ конкурента с гистерезисом tol
                    if float(product2) <= float(comp_min_now) + float(WB_TOLERANCE_RUB):
                        _LG_MODULE.info(
                            "🛑 Достигнут минимум конкурента: наш product=%.2f ≤ comp_min=%.2f (+tol %.1f) — останавливаемся.",
                            float(product2), float(comp_min_now), float(WB_TOLERANCE_RUB)
                        )
                        ok = True
                        break
            except Exception as _e:
                _LG_MODULE.debug(f"comp_min early-exit check skipped: {_e}")
            # <<< PATCH: correct min-competitor exit condition (END)



            # обновляем «последнюю цену для текущего SPP» — теперь базой станет этот шаг
            try:
                state.last_price_for_spp = int(final_price)
                state.last_spp = int(spp2)
            except Exception:
                pass

            pv2 = _pack_prices(p)
            pv2.product = float(product2)
            pv2.comp_min = min([c for c in (comp_prices2 or []) if c is not None], default=None)

            calc2, final2_ideal, meta2 = compute_price_details(
                strategy, sv, pv2, int(spp2), category_discounts=cat_discounts
            )
            target2 = int(max(int(calc2), int(sv.limit_rub or 0)))

            # 3) лимит-пол + SPP не изменился → ранний выход
            if int(sv.limit_rub or 0) > 0 and int(final_price) == int(sv.limit_rub) and int(spp2) == int(spp):
                _LG_MODULE.info("🛑 limit_rub активен и SPP не изменился — переходим к следующему артикулу.")
                ok = True
                break

            # 4) обновляем историю для детекции «пилы»
            state.note(price=int(final_price), spp=int(spp), product=float(prev_product or 0.0))

            # 5) адаптивное решение следующей цены
            next_price, reason = next_price_adaptive(
                price_now=int(final_price),
                target_price=int(target2),
                spp_prev=int(spp),
                spp_now=int(spp2),
                discount_pct=float(sv.discount or 0),
                comp_min=float(pv2.comp_min or 0),
                limit_floor=int(sv.limit_rub or 0),
                state=state,
            )
            _LG_MODULE.info(
                "🔸 Новая рассчитанная цена (адаптивно): %s [%s]; edge_bad_price=%s; good_price=%s (SPP=%s%%)",
                next_price, reason,
                (getattr(state, 'edge_bad_price', None) if hasattr(state, 'edge_bad_price') else '—'),
                (getattr(state, 'good_price', None) if hasattr(state, 'good_price') else '—'),
                (getattr(state, 'good_spp', None) if hasattr(state, 'good_spp') else '—'),
            )

            # === Ранний выход: не даём прыгать обратно на цену-срыва
            try:
                if getattr(state, "edge_bad_price", None) is not None and int(next_price) == int(
                        state.edge_bad_price):
                    _LG_MODULE.info(
                        "🛑 Кандидат равен захваченному price срыва %s — выходим. "
                        "Минимальная стабильная цена найдена на предыдущем шаге.",
                        state.edge_bad_price
                    )
                    ok = True
            except Exception as _e:
                _LG_MODULE.debug(f"edge_bad_price guard skipped: {_e}")

            if int(next_price) != int(final_price):
                if int(next_price) <= 0:
                    _LG_MODULE.error(f"🚫 Отказ от отправки некорректного price={next_price} (≤ 0)")
                    break
                _LG_MODULE.info(f"📡 Отправляем новый price={next_price} для товара {nmID} в WB API...")
                await limiter.wait()
                await update_wb_price(item.nmID, int(next_price))
                final_price = int(next_price)
                prev_product = float(product2)
                # остаёмся в ретесте — ждём следующий реальный product
                continue

            # 6) next_price == final_price → проверяем, выполнена ли стратегия («минимальная, но держит»)
            if is_strategy_done(
                    price_now=int(final_price),
                    spp_now=int(spp2),
                    discount_pct=float(sv.discount or 0),
                    comp_min=float(pv2.comp_min or 0),
                    limit_floor=int(sv.limit_rub or 0),
                    state=state,
            ):
                _LG_MODULE.info(
                    "🎯 Стратегия выполнена: price=%s удерживает target=%s; следующий шаг вниз ломает цель.",
                    final_price, (pv2.comp_min if pv2.comp_min is not None else "—"),
                )
                ok = True
                break

            # 7) микродельты — выходим (или продолжаем до исчерпания «основных» попыток)
            spp_delta = abs(float(spp2) - float(spp))
            prod_delta = abs(float(product2 or 0) - float(prev_product or 0))
            if spp_delta < 1.0 and prod_delta < 1.0:
                if is_last_changed_attempt:
                    _LG_MODULE.info("⛔ Ретест: попытки исчерпаны. Изменений нет (ΔSPP<1 п.п., Δproduct<1 ₽).")
                else:
                    _LG_MODULE.info(
                        "🛑 Изменений нет (ΔSPП<1 п.п., Δproduct<1 ₽) — продолжаем до исчерпания попыток.")
                ok = True
                break

            # 8) не достигли цели — идём на следующую «основную» попытку
            prev_product = float(product2)
            spp = int(spp2)
            #continue  # ← это последний оператор ВНУТРИ while

            # ←← ВЫХОД ИЗ while changed_attempt < changed_attempts_max

            # финальные логи ретеста (один раз после выхода из while)
            if ok:
                _LG_MODULE.info(f"✅ Цена {final_price} для товара {item.nmID} успешно обновлена в Wildberries")
            else:
                _LG_MODULE.info(
                    f"⚠️ Не удалось добиться стабильного соответствия за {changed_attempts_max} попыток для {item.nmID}"
                )

            # переходим к следующему артикулу
            continue



    else:
        # ⬇️ Равенство final vs price_now: корректно логируем «совпало из-за лимита»
        if (meta.get("limit_hit") and int(final_price) == int(sv.limit_rub)) or (
                int(final_price) == int(sv.limit_rub) and int(calc_price) != int(final_price)
        ):
            _LG_MODULE.info(
                "⚠️ Цена %s достигла лимита: calc=%s → final=%s (limit=%s). "
                "Отправка не требуется, стратегия ограничена нижней границей.",
                item.nmID, calc_price, final_price, sv.limit_rub
            )
        else:
            _LG_MODULE.info(f"✅ Цена {item.nmID} уже соответствует стратегии — отправка не требуется.")
