from dataclasses import replace
import json
import time
from ..models import Quote, QuoteStatus
from ..security import sanitize_headers, sanitize_text, sanitize_url

# Verified from official Jupiter Swap v1 docs + captured live HTTP 400 response
# (raw_ref: 2026-10-20/pilot_quote.jsonl#1273, body: {"error":"No routes found","errorCode":"NO_ROUTES_FOUND"}).
VERIFIED_NO_ROUTE_CODES = frozenset({
    (400, 'errorCode', 'NO_ROUTES_FOUND'),
})


def classify(
    status: int,
    text: str,
    verified_no_route_codes: frozenset = VERIFIED_NO_ROUTE_CODES,
    expected_input_mint: str | None = None,
    expected_output_mint: str | None = None,
    expected_in_amount: int | None = None,
) -> Quote:
    try:
        body = json.loads(text)
    except ValueError:
        return Quote(QuoteStatus.SOURCE_ERROR, raw=text, error='BAD_JSON', http_status=status)
    if not isinstance(body, dict):
        return Quote(QuoteStatus.SOURCE_ERROR, raw=text, error='BAD_SHAPE', http_status=status)

    if status == 200:
        out_amount = body.get('outAmount')
        if not (
            isinstance(out_amount, str)
            and out_amount.isascii()
            and out_amount.isdecimal()
            and int(out_amount) > 0
        ):
            return Quote(QuoteStatus.SOURCE_ERROR, raw=text, error='INVALID_AMOUNT', http_status=status)

        if expected_input_mint is not None and body.get('inputMint') != expected_input_mint:
            return Quote(QuoteStatus.SOURCE_ERROR, raw=text, error='INPUT_MINT_MISMATCH', http_status=status)

        if expected_output_mint is not None and body.get('outputMint') != expected_output_mint:
            return Quote(QuoteStatus.SOURCE_ERROR, raw=text, error='OUTPUT_MINT_MISMATCH', http_status=status)

        if expected_in_amount is not None:
            in_amount = body.get('inAmount')
            if not (
                isinstance(in_amount, str)
                and in_amount.isascii()
                and in_amount.isdecimal()
                and int(in_amount) > 0
            ):
                return Quote(QuoteStatus.SOURCE_ERROR, raw=text, error='INVALID_IN_AMOUNT', http_status=status)
            if int(in_amount) != expected_in_amount:
                return Quote(QuoteStatus.SOURCE_ERROR, raw=text, error='IN_AMOUNT_MISMATCH', http_status=status)

        return Quote(QuoteStatus.FOUND, int(out_amount), text, http_status=status)

    for rule in verified_no_route_codes:
        if isinstance(rule, tuple) and len(rule) == 3:
            exp_status, exp_field, exp_code = rule
            if status == exp_status and body.get(exp_field) == exp_code:
                return Quote(QuoteStatus.ROUTE_LOSS, raw=text, http_status=status)
        elif isinstance(rule, str):
            error_code = body.get('errorCode') or body.get('error')
            if status in (400, 404) and error_code == rule:
                return Quote(QuoteStatus.ROUTE_LOSS, raw=text, http_status=status)
    return Quote(QuoteStatus.SOURCE_ERROR, raw=text, error=f'HTTP_{status}', http_status=status)


class JupiterClient:
    """Jupiter Swap API v1 client (Metis routing engine).

    Note: This queries Jupiter's Metis routing engine via GET /swap/v1/quote.
    Lack of a route in Metis does not imply absence of a route across all Jupiter routing engines.
    Single-instance client rate-limiting is enforced; this is NOT a multi-process global rate limiter.
    """

    DEFAULT_BASE_URL = 'https://api.jup.ag/swap/v1'

    def __init__(
        self,
        http,
        base_url: str = DEFAULT_BASE_URL,
        api_key: str | None = None,
        verified_no_route_codes: frozenset = VERIFIED_NO_ROUTE_CODES,
        min_interval: float = 2.1,
        time_func=time.monotonic,
        sleep_func=time.sleep,
        wall_time_func=None,
    ):
        self.http = http
        self.base_url = (base_url or self.DEFAULT_BASE_URL).rstrip('/')
        self.api_key = api_key
        self.codes = verified_no_route_codes
        self.min_interval = min_interval
        self.time_func = time_func
        self.sleep_func = sleep_func
        if wall_time_func is not None:
            self.wall_time_func = wall_time_func
        elif time_func is not time.monotonic:
            self.wall_time_func = time_func
        else:
            self.wall_time_func = time.time
        self.last_request_at: float | None = None
        self.retry_after_until: float = 0.0
        self.last_limiter_wait: float = 0.0
        self.last_http_latency: float = 0.0
        self.last_http_status: int | None = None

    @property
    def safe_url(self) -> str:
        return sanitize_url(self.base_url)

    def safe_headers(self) -> dict:
        headers = {'x-api-key': self.api_key} if self.api_key else {}
        return sanitize_headers(headers)

    def __repr__(self) -> str:
        key_state = "'[REDACTED]'" if self.api_key else "None"
        return f"JupiterClient(base_url={self.safe_url!r}, api_key={key_state})"

    def format_exception(self, exc: BaseException) -> str:
        secrets = [self.api_key] if self.api_key else None
        return f"{type(exc).__name__}: {sanitize_text(str(exc), secrets=secrets)}"

    def quote(
        self,
        input_mint: str,
        output_mint: str,
        amount: int,
        dexes: list[str] | str | None = None,
        only_direct_routes: bool = False,
    ) -> Quote:
        if not isinstance(amount, int) or isinstance(amount, bool) or amount <= 0:
            raise ValueError('positive integer raw quantity required')

        t_start = self.time_func()
        wait_time = 0.0
        if self.last_request_at is not None:
            elapsed = t_start - self.last_request_at
            if elapsed < self.min_interval:
                wait_time = self.min_interval - elapsed
        if self.retry_after_until > t_start + wait_time:
            wait_time = self.retry_after_until - t_start

        if wait_time > 0:
            self.sleep_func(wait_time)

        limiter_wait = self.time_func() - t_start
        self.last_limiter_wait = limiter_wait

        headers = {}
        if self.api_key:
            headers['x-api-key'] = self.api_key

        params = {
            'inputMint': input_mint,
            'outputMint': output_mint,
            'amount': str(amount),
        }
        if dexes:
            if isinstance(dexes, (list, tuple)):
                params['dexes'] = ','.join(dexes)
            else:
                params['dexes'] = str(dexes)
        if only_direct_routes:
            params['onlyDirectRoutes'] = 'true'

        t_http_start = self.time_func()
        try:
            r = self.http.get(
                self.base_url + '/quote',
                params=params,
                headers=headers,
                timeout=15,
            )
            t_http_end = self.time_func()
            http_latency = t_http_end - t_http_start
            self.last_http_latency = http_latency
            self.last_request_at = t_http_end
            self.last_http_status = r.status_code

            if r.status_code == 429:
                retry_after_val = r.headers.get('Retry-After')
                if retry_after_val:
                    try:
                        self.retry_after_until = self.time_func() + float(retry_after_val)
                    except ValueError:
                        pass

            q = classify(
                r.status_code,
                r.text,
                self.codes,
                expected_input_mint=input_mint,
                expected_output_mint=output_mint,
                expected_in_amount=amount,
            )
            taken_at_wall = float(self.wall_time_func())
            return replace(
                q,
                http_status=r.status_code,
                latency_s=http_latency,
                limiter_wait_s=limiter_wait,
                taken_at=taken_at_wall,
            )
        except Exception as e:
            t_http_end = self.time_func()
            http_latency = t_http_end - t_http_start
            self.last_http_latency = http_latency
            self.last_request_at = t_http_end
            self.last_http_status = None
            taken_at_wall = float(self.wall_time_func())
            return Quote(
                QuoteStatus.SOURCE_ERROR,
                error=type(e).__name__,
                http_status=None,
                latency_s=http_latency,
                limiter_wait_s=limiter_wait,
                taken_at=taken_at_wall,
            )

    def quote_many(self, requests: list[tuple]) -> list[Quote]:
        """Sequential polling across multiple quote requests using the same rate limiter and interval.

        Each returned Quote contains its own per-request metadata (http_status, latency_s, limiter_wait_s).
        """
        results: list[Quote] = []
        for req in requests:
            in_mint = req[0]
            out_mint = req[1]
            amt = req[2]
            dexes = req[3] if len(req) > 3 else None
            only_direct = req[4] if len(req) > 4 else False
            results.append(self.quote(in_mint, out_mint, amt, dexes=dexes, only_direct_routes=only_direct))
        return results

    def swap_instructions(
        self,
        quote_response: str | dict,
        user_public_key: str,
        *,
        wrap_and_unwrap_sol: bool = True,
        dynamic_compute_unit_limit: bool = True,
    ) -> "SwapInstructionsResult":
        """Fetch swap instructions via POST /swap/v1/swap-instructions using the shared rate limiter.

        Read-only helper used solely to assemble unsigned transactions for RPC simulateTransaction.
        Any HTTP/network/schema error returns status='SOURCE_ERROR'.
        """
        if isinstance(quote_response, str):
            try:
                quote_obj = json.loads(quote_response)
            except ValueError:
                return SwapInstructionsResult(
                    status="SOURCE_ERROR",
                    raw=quote_response,
                    error="BAD_QUOTE_JSON",
                    taken_at=float(self.wall_time_func()),
                )
        elif isinstance(quote_response, dict):
            quote_obj = quote_response
        else:
            return SwapInstructionsResult(
                status="SOURCE_ERROR",
                error="BAD_QUOTE_TYPE",
                taken_at=float(self.wall_time_func()),
            )

        if not isinstance(user_public_key, str) or not user_public_key.strip():
            raise ValueError("non-empty user_public_key required")

        t_start = self.time_func()
        wait_time = 0.0
        if self.last_request_at is not None:
            elapsed = t_start - self.last_request_at
            if elapsed < self.min_interval:
                wait_time = self.min_interval - elapsed
        if self.retry_after_until > t_start + wait_time:
            wait_time = self.retry_after_until - t_start

        if wait_time > 0:
            self.sleep_func(wait_time)

        limiter_wait = self.time_func() - t_start
        self.last_limiter_wait = limiter_wait

        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["x-api-key"] = self.api_key

        payload = {
            "quoteResponse": quote_obj,
            "userPublicKey": user_public_key,
            "wrapAndUnwrapSol": bool(wrap_and_unwrap_sol),
            "dynamicComputeUnitLimit": bool(dynamic_compute_unit_limit),
        }

        t_http_start = self.time_func()
        try:
            r = self.http.post(
                self.base_url + "/swap-instructions",
                json=payload,
                headers=headers,
                timeout=15,
            )
            t_http_end = self.time_func()
            http_latency = t_http_end - t_http_start
            self.last_http_latency = http_latency
            self.last_request_at = t_http_end
            self.last_http_status = r.status_code
            taken_at_wall = float(self.wall_time_func())

            if r.status_code == 429:
                retry_after_val = r.headers.get("Retry-After") if hasattr(r, "headers") and r.headers else None
                if retry_after_val:
                    try:
                        self.retry_after_until = self.time_func() + float(retry_after_val)
                    except ValueError:
                        pass

            if r.status_code != 200:
                return SwapInstructionsResult(
                    status="SOURCE_ERROR",
                    raw=r.text,
                    error=f"HTTP_{r.status_code}",
                    http_status=r.status_code,
                    latency_s=http_latency,
                    limiter_wait_s=limiter_wait,
                    taken_at=taken_at_wall,
                )

            try:
                body = json.loads(r.text)
            except ValueError:
                return SwapInstructionsResult(
                    status="SOURCE_ERROR",
                    raw=r.text,
                    error="BAD_JSON",
                    http_status=r.status_code,
                    latency_s=http_latency,
                    limiter_wait_s=limiter_wait,
                    taken_at=taken_at_wall,
                )

            if not isinstance(body, dict) or "error" in body or not isinstance(body.get("swapInstruction"), dict):
                err_msg = body.get("error") if isinstance(body, dict) else "MISSING_SWAP_INSTRUCTION"
                return SwapInstructionsResult(
                    status="SOURCE_ERROR",
                    raw=r.text,
                    error=f"SWAP_IX_ERROR:{err_msg}",
                    http_status=r.status_code,
                    latency_s=http_latency,
                    limiter_wait_s=limiter_wait,
                    taken_at=taken_at_wall,
                )

            return SwapInstructionsResult(
                status="OK",
                instructions_data=body,
                raw=r.text,
                error=None,
                http_status=r.status_code,
                latency_s=http_latency,
                limiter_wait_s=limiter_wait,
                taken_at=taken_at_wall,
            )
        except Exception as e:
            t_http_end = self.time_func()
            http_latency = t_http_end - t_http_start
            self.last_http_latency = http_latency
            self.last_request_at = t_http_end
            self.last_http_status = None
            taken_at_wall = float(self.wall_time_func())
            return SwapInstructionsResult(
                status="SOURCE_ERROR",
                error=type(e).__name__,
                http_status=None,
                latency_s=http_latency,
                limiter_wait_s=limiter_wait,
                taken_at=taken_at_wall,
            )


class SwapInstructionsResult:
    """Result container for Jupiter /swap/v1/swap-instructions."""

    def __init__(
        self,
        status: str,
        instructions_data: dict | None = None,
        raw: str = "",
        error: str | None = None,
        http_status: int | None = None,
        latency_s: float = 0.0,
        limiter_wait_s: float = 0.0,
        taken_at: float = 0.0,
    ):
        self.status = status
        self.instructions_data = instructions_data
        self.raw = raw
        self.error = error
        self.http_status = http_status
        self.latency_s = latency_s
        self.limiter_wait_s = limiter_wait_s
        self.taken_at = taken_at


