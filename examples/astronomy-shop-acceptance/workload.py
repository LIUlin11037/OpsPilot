"""Generate bounded traffic in the isolated Astronomy Shop experiment."""

import argparse
import json
import secrets
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen


def loopback_url(value: str) -> str:
    parsed = urlsplit(value)
    if parsed.scheme != "http" or parsed.hostname != "127.0.0.1" or parsed.port is None:
        raise argparse.ArgumentTypeError("Use a local experiment URL, http://127.0.0.1:PORT.")
    if parsed.path not in ("", "/") or parsed.username is not None or parsed.query or parsed.fragment:
        raise argparse.ArgumentTypeError("Use the experiment's origin URL without credentials or a path.")
    return value.rstrip("/")


def utc(seconds: int) -> str:
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat(timespec="seconds")


def post(url: str, payload: dict, trace_id: str) -> tuple[int, dict]:
    request = Request(url, data=json.dumps(payload).encode(), headers={
        "Content-Type": "application/json",
        "traceparent": f"00-{trace_id}-{secrets.token_hex(8)}-01",
        "baggage": "synthetic_request=true",
    })
    try:
        response = urlopen(request, timeout=10)
    except HTTPError as error:
        response = error
    with response:
        return response.status, json.loads(response.read())


def place_order(origin: str, order: dict) -> dict:
    user = f"opspilot-{secrets.token_hex(8)}"
    cart_trace, order_trace = secrets.token_hex(16), secrets.token_hex(16)
    cart_status, _ = post(f"{origin}/api/cart", {
        "userId": user, "item": {"productId": "OLJCESPC7Z", "quantity": 1},
    }, cart_trace)
    if cart_status != 200:
        raise RuntimeError(f"Cart returned HTTP {cart_status}.")
    status, body = post(f"{origin}/api/checkout?currencyCode=USD", {
        **order, "userId": user, "userCurrency": "USD",
    }, order_trace)
    return {
        "time": utc(int(time.time())), "trace_id": order_trace, "cart_trace_id": cart_trace,
        "status": status, "body": {key: body[key] for key in ("error", "code", "orderId") if key in body},
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--origin", type=loopback_url, required=True)
    parser.add_argument("--orders", type=Path, required=True, help="The upstream load generator people.json.")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--expected-status", type=int, choices=(200, 422, 500), required=True)
    parser.add_argument("--smoke", action="store_true", help="One order, without a historical window.")
    args = parser.parse_args()

    demo_order = json.loads(args.orders.read_text(encoding="utf-8"))[0]
    start = int(time.time())
    records = []
    with args.output.open("x", encoding="utf-8") as output:
        for delay in ((0,) if args.smoke else (12, 18, 24, 36, 42, 48)):
            time.sleep(max(0, start + delay - time.time()))
            observed = place_order(args.origin, demo_order)
            records.append(observed)
            print(f"{observed['trace_id']} HTTP {observed['status']}", flush=True)
            if observed["status"] != args.expected_status:
                json.dump({"requests": records}, output, indent=2)
                raise RuntimeError(f"Expected checkout HTTP {args.expected_status}.")
        end = start + 70
        if not args.smoke:
            time.sleep(max(0, end - time.time()))
        window = {} if args.smoke else {"start": utc(start), "end": utc(end)}
        json.dump({**window, "requests": records}, output, indent=2)


if __name__ == "__main__":
    main()
