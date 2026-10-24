from dataclasses import dataclass
import json
from ..security import sanitize_text, sanitize_url

MAX_MULTIPLE_ACCOUNTS = 100


@dataclass(frozen=True)
class RpcBatchChunk:
    addresses: list[str]
    accounts: dict[str, dict | None]
    raw_text: str
    context_slot: int | None
    error: str | None = None


class SolanaRpc:
    """Read-only JSON-RPC adapter."""
    def __init__(self,url,http):
        self.url,self.http=url,http

    @property
    def safe_url(self) -> str:
        return sanitize_url(self.url)

    def __repr__(self) -> str:
        return f"SolanaRpc(url={self.safe_url!r})"

    def format_exception(self, exc: BaseException) -> str:
        return f"{type(exc).__name__}: {sanitize_text(str(exc))}"

    def get_account(self,address):
        try:
            r=self.http.post(self.url,json={'jsonrpc':'2.0','id':1,'method':'getAccountInfo',
                'params':[address,{'encoding':'base64','commitment':'confirmed'}]},timeout=15)
            if r.status_code!=200:
                return None,r.text,f'HTTP_{r.status_code}'
            body=json.loads(r.text)
            if not isinstance(body,dict) or 'error' in body or 'result' not in body:
                return None,r.text,'RPC_ERROR_OR_SHAPE'
            return body['result'],r.text,None
        except Exception as e:
            return None,'',type(e).__name__

    def get_multiple_accounts(
        self,
        addresses: list[str],
        chunk_size: int = MAX_MULTIPLE_ACCOUNTS,
    ) -> list[RpcBatchChunk]:
        """Fetch accounts in chunks of up to 100 addresses without dataSlice.

        - If len(addresses) == 0: returns [].
        - If len(addresses) == 1: uses legacy get_account(address) path.
        - If len(addresses) > 1: calls getMultipleAccounts in chunks of up to 100 addresses.
        - Never retries silently. Null accounts remain None in chunk.accounts[addr].
        """
        if chunk_size <= 0 or chunk_size > MAX_MULTIPLE_ACCOUNTS:
            raise ValueError(f"chunk_size must be between 1 and {MAX_MULTIPLE_ACCOUNTS}")
        if not addresses:
            return []

        if len(addresses) == 1:
            addr = addresses[0]
            res, raw_text, err = self.get_account(addr)
            if err or not isinstance(res, dict):
                return [
                    RpcBatchChunk(
                        addresses=[addr],
                        accounts={addr: None},
                        raw_text=raw_text,
                        context_slot=None,
                        error=err or "RPC_ERROR_OR_SHAPE",
                    )
                ]
            ctx = res.get("context")
            ctx_slot = ctx.get("slot") if isinstance(ctx, dict) else None
            val = res.get("value")
            return [
                RpcBatchChunk(
                    addresses=[addr],
                    accounts={addr: val if isinstance(val, dict) else None},
                    raw_text=raw_text,
                    context_slot=ctx_slot,
                    error=None,
                )
            ]

        chunks: list[RpcBatchChunk] = []
        for i in range(0, len(addresses), chunk_size):
            chunk_addrs = list(addresses[i : i + chunk_size])
            try:
                r = self.http.post(
                    self.url,
                    json={
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "getMultipleAccounts",
                        "params": [
                            chunk_addrs,
                            {"encoding": "base64", "commitment": "confirmed"},
                        ],
                    },
                    timeout=15,
                )
                if r.status_code != 200:
                    chunks.append(
                        RpcBatchChunk(
                            addresses=chunk_addrs,
                            accounts={a: None for a in chunk_addrs},
                            raw_text=r.text,
                            context_slot=None,
                            error=f"HTTP_{r.status_code}",
                        )
                    )
                    continue

                body = json.loads(r.text)
                if not isinstance(body, dict) or "error" in body or "result" not in body:
                    chunks.append(
                        RpcBatchChunk(
                            addresses=chunk_addrs,
                            accounts={a: None for a in chunk_addrs},
                            raw_text=r.text,
                            context_slot=None,
                            error="RPC_ERROR_OR_SHAPE",
                        )
                    )
                    continue

                result = body["result"]
                if not isinstance(result, dict):
                    chunks.append(
                        RpcBatchChunk(
                            addresses=chunk_addrs,
                            accounts={a: None for a in chunk_addrs},
                            raw_text=r.text,
                            context_slot=None,
                            error="RPC_ERROR_OR_SHAPE",
                        )
                    )
                    continue

                ctx = result.get("context")
                ctx_slot = ctx.get("slot") if isinstance(ctx, dict) else None
                values = result.get("value")
                if not isinstance(values, list) or len(values) != len(chunk_addrs):
                    chunks.append(
                        RpcBatchChunk(
                            addresses=chunk_addrs,
                            accounts={a: None for a in chunk_addrs},
                            raw_text=r.text,
                            context_slot=ctx_slot,
                            error="RPC_VALUE_LENGTH_MISMATCH",
                        )
                    )
                    continue

                acct_map: dict[str, dict | None] = {}
                for addr, item in zip(chunk_addrs, values):
                    acct_map[addr] = item if isinstance(item, dict) else None

                chunks.append(
                    RpcBatchChunk(
                        addresses=chunk_addrs,
                        accounts=acct_map,
                        raw_text=r.text,
                        context_slot=ctx_slot,
                        error=None,
                    )
                )
            except Exception as e:
                chunks.append(
                    RpcBatchChunk(
                        addresses=chunk_addrs,
                        accounts={a: None for a in chunk_addrs},
                        raw_text="",
                        context_slot=None,
                        error=type(e).__name__,
                    )
                )
        return chunks

    def get_token_largest_accounts(self, mint: str) -> tuple[dict | None, str, str | None]:
        """Read-only JSON-RPC call to getTokenLargestAccounts(mint, commitment='confirmed').

        Returns (result_dict, raw_text, error_str).
        """
        try:
            r = self.http.post(
                self.url,
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "getTokenLargestAccounts",
                    "params": [mint, {"commitment": "confirmed"}],
                },
                timeout=15,
            )
            if r.status_code != 200:
                return None, r.text, f"HTTP_{r.status_code}"
            body = json.loads(r.text)
            if not isinstance(body, dict) or "error" in body or "result" not in body:
                return None, r.text, "RPC_ERROR_OR_SHAPE"
            res = body["result"]
            if not isinstance(res, dict) or not isinstance(res.get("value"), list):
                return None, r.text, "RPC_ERROR_OR_SHAPE"
            return res, r.text, None
        except Exception as e:
            return None, "", type(e).__name__

    def simulate_transaction(
        self,
        tx_b64: str,
        *,
        sig_verify: bool = False,
        replace_recent_blockhash: bool = True,
    ) -> tuple[dict | None, str, str | None]:
        """Read-only JSON-RPC call to simulateTransaction.

        NEVER broadcasts a transaction or modifies on-chain state.
        Returns (result_dict, raw_text, error_str).
        """
        try:
            r = self.http.post(
                self.url,
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "simulateTransaction",
                    "params": [
                        tx_b64,
                        {
                            "encoding": "base64",
                            "commitment": "confirmed",
                            "sigVerify": bool(sig_verify),
                            "replaceRecentBlockhash": bool(replace_recent_blockhash),
                        },
                    ],
                },
                timeout=15,
            )
            if r.status_code != 200:
                return None, r.text, f"HTTP_{r.status_code}"
            body = json.loads(r.text)
            if not isinstance(body, dict) or "error" in body or "result" not in body:
                err_code = None
                if isinstance(body, dict) and isinstance(body.get("error"), dict):
                    err_code = body["error"].get("message") or body["error"].get("code")
                return None, r.text, f"RPC_ERROR:{err_code}" if err_code else "RPC_ERROR_OR_SHAPE"
            res = body["result"]
            if not isinstance(res, dict) or not isinstance(res.get("value"), dict):
                return None, r.text, "RPC_ERROR_OR_SHAPE"
            return res, r.text, None
        except Exception as e:
            return None, "", type(e).__name__



