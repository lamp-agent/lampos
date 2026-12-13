"""A customer needs only the local inbox URL and their own demo login."""
import argparse
import json
import os
import re
import time
from contextlib import closing
from http.client import HTTPConnection, HTTPException
from urllib.parse import urlsplit


def call(url, token, body=None, query="", slug="case-1", *, feedback_id=None, reviews=False, review_id=None):
    with closing(HTTPConnection("127.0.0.1", urlsplit(url).port, timeout=30)) as conn:
        headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json"}
        path = f"/rooms/{slug}/messages"
        if reviews or review_id is not None:
            path = f"/rooms/{slug}/briefing-reviews"
            if review_id is not None:
                path += f"/{review_id}"
        elif feedback_id is not None:
            path += f"/{feedback_id}/feedback"
        conn.request("POST" if body is not None else "GET", path + query,
                     json.dumps(body) if body is not None else None, headers)
        response = conn.getresponse()
        return response.status, None if response.status == 204 else json.load(response)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--room", default="case-1")
    parser.add_argument("--after", type=int, default=0)
    parser.add_argument("--request-id", help="Send a message. Reuse this ID for an identical retry.")
    parser.add_argument("--text")
    parser.add_argument("--negative", metavar="ANSWER_ID", help="Rate one direct reply negatively. Briefings are excluded.")
    parser.add_argument("--reason", help="Optional reason code for --negative. See README.md.")
    parser.add_argument("--reviews", action="store_true", help="List complete briefing batches in this room.")
    parser.add_argument("--show-briefing", metavar="BATCH_ID", help="Read the exact inbox notice for a published batch.")
    parser.add_argument("--review", metavar="BATCH_ID", help="Review one displayed batch using its local ID.")
    parser.add_argument("--expect", choices=("publish", "suppress"), help="What should have happened in this batch?")
    parser.add_argument("--message-id", help="Local message ID from --show-briefing. Required for a content verdict.")
    parser.add_argument("--content-verdict", choices=("correct", "incorrect"),
                        help="Was the wanted briefing accurate? Requires --expect publish.")
    args = parser.parse_args()
    if (args.request_id is None) != (args.text is None) or args.after < 0:
        parser.error("Supply --request-id and --text together. Use a nonnegative --after.")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", args.room):
        parser.error("Use a short room name with letters, digits, underscores or hyphens.")
    if args.reason is not None and args.negative is None:
        parser.error("--reason requires --negative ANSWER_ID.")
    if (args.review is None) != (args.expect is None):
        parser.error("Supply --review BATCH_ID and --expect together.")
    if args.show_briefing is not None and (args.review is not None or args.reviews or args.after
            or args.negative is not None or args.request_id is not None
            or not re.fullmatch(r"[a-f0-9]{32}", args.show_briefing)):
        parser.error("Use --show-briefing BATCH_ID as a separate read.")
    if (args.content_verdict is None) != (args.message_id is None) or (
            args.message_id is not None and (args.expect != "publish" or not re.fullmatch(r"[a-f0-9]{32}", args.message_id))):
        parser.error("Supply --review BATCH_ID --expect publish --message-id MESSAGE_ID and --content-verdict together.")
    if ((args.reviews or args.review is not None) and (args.negative is not None or args.request_id is not None)
            or args.review is not None and (args.reviews or args.after or not re.fullmatch(r"[a-f0-9]{32}", args.review))):
        parser.error("Choose one action. Use the displayed batch ID to submit a review.")
    if args.negative is not None and (args.request_id is not None or args.after or
                                      not re.fullmatch(r"[a-f0-9]{32}", args.negative)):
        parser.error("Rate a single direct reply using its displayed ID and room.")
    token = os.environ["DESK_ALICE_TOKEN"]
    url = "http://127.0.0.1:" + os.getenv("DESK_PORT", "8787")
    if args.show_briefing:
        status, message = call(url, token, slug=args.room, review_id=args.show_briefing)
        if status != 200:
            raise SystemExit(f"Could not read this briefing (HTTP {status}). Check the batch and sync messages.")
        print(json.dumps(message))
        return
    if args.reviews:
        status, page = call(url, token, slug=args.room, reviews=True, query=f"?after={args.after}")
        if status != 200:
            raise SystemExit(f"Could not list briefing reviews (HTTP {status}).")
        print(json.dumps(page))
        return
    if args.review is not None:
        body = {"expected_decision": args.expect}
        if args.content_verdict is not None:
            body.update(message_id=args.message_id, content_verdict=args.content_verdict)
        status, _ = call(url, token, body, slug=args.room, review_id=args.review)
        if status != 204:
            raise SystemExit(f"Review failed (HTTP {status}). Check the batch ID and original expectation.")
        print("Review accepted.")
        return
    if args.negative is not None:
        data = {"rating": "negative"}
        if args.reason is not None:
            data["reason"] = args.reason
        status, _ = call(url, token, data, slug=args.room, feedback_id=args.negative)
        if status != 204:
            raise SystemExit(f"Feedback failed (HTTP {status}). Check the answer ID and original reason.")
        print("Feedback accepted.")
        return
    message = None
    if args.request_id is not None:
        status, receipt = call(url, token, {"request_id": args.request_id, "text": args.text}, slug=args.room)
        if status != 202:
            raise SystemExit(f"Send failed (HTTP {status}). Check the request ID and application settings.")
        message = receipt["message_id"]
    cursor, deadline = args.after, time.monotonic() + 30
    while time.monotonic() < deadline:
        status, page = call(url, token, query=f"?after={cursor}", slug=args.room)
        if status != 200:
            raise SystemExit(f"Read failed (HTTP {status}). Resume with --after {cursor}.")
        for item in page["messages"]:
            print(json.dumps(item), flush=True)
            if message and item["role"] == "assistant" and not item.get("proactive") and item["reply_to"] == message:
                message = None
        cursor = page["cursor"]
        if not page["more"]:
            if not message:
                return
            time.sleep(.75)
    raise SystemExit(f"Still waiting. Resume with --after {cursor}.")


if __name__ == "__main__":
    try:
        main()
    except (KeyError, OSError, ValueError, HTTPException):
        raise SystemExit("Check the running inbox and DESK_ALICE_TOKEN. Retry using the same arguments.") from None
