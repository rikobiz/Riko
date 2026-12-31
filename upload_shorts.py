"""@rikobiz YouTube Shorts & Long-Form Auto-Uploader (Drive + Sheets -> YouTube Data API v3).

Reads pending rows from 'Upload Queue' (A:R) where:
  - Column P (YouTube Status) == "Ready for Upload"
  - Column B (Format) != "IG Reel Only"
  - Column R (YouTube Video ID) is empty (or starts with "ERROR:")

Built for GitHub Actions (Python 3.13) and late-2026 YouTube Data API v3 rules:
  - Explicitly sets status.privacyStatus="private" (omitting defaults to public since Nov 2, 2026).
  - Explicitly sets paidProductPlacementDetails.hasPaidProductPlacement (no default since Nov 16, 2026).
  - Explicitly sets status.containsSyntheticMedia and status.selfDeclaredMadeForKids=False.
  - Polls videos.list until processing finishes, then calls thumbnails.set (Shorts supported since Nov 3, 2026; max 50 MB).
  - Stops cleanly on HTTP 403 quotaExceeded (resets midnight Pacific Time).
"""

from __future__ import annotations

import io
import json
import mimetypes
import os
import re
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaFileUpload, MediaIoBaseDownload

SCOPES = [
    "https://www.googleapis.com/auth/youtube.force-ssl",
    "https://www.googleapis.com/auth/drive.readonly",
    "https://www.googleapis.com/auth/spreadsheets",
]

QUEUE_SHEET = "Upload Queue"
CONFIG_SHEET = "Channel Config"
IST = timezone(timedelta(hours=5, minutes=30), name="IST")

# Column indices (0-based) for 'Upload Queue' A:R
COL_EPISODE_ID = 0
COL_FORMAT = 1
COL_TITLE = 2
COL_VIDEO_FILENAME = 3
COL_COVER_FILENAME = 4
COL_DESCRIPTION = 5
COL_TAGS = 6
COL_POST_TIME_IST = 7
COL_CTA_KEYWORD = 8
COL_PDF_LINK = 9
COL_PLAYLIST_NAME = 10
COL_AI_DISCLOSURE = 11
COL_PAID_PROMO = 12
COL_DRIVE_VIDEO_LINK = 13
COL_DRIVE_COVER_LINK = 14
COL_YT_STATUS = 15
COL_IG_STATUS = 16
COL_YT_VIDEO_ID = 17

MAX_TITLE_CHARS = 100
MAX_DESCRIPTION_BYTES = 5000
MAX_TAGS_CHARS = 500
MAX_THUMBNAIL_BYTES = 50 * 1024 * 1024  # 50 MB limit (Sep 14, 2026)
RETRYABLE_HTTP_STATUS = {500, 502, 503, 504}


def env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "y"}


def append_summary(line: str) -> None:
    print(line, flush=True)
    summary_path = os.getenv("GITHUB_STEP_SUMMARY")
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as fh:
            fh.write(line + "\n")


def get_cell(row: list[str], idx: int) -> str:
    return str(row[idx]).strip() if idx < len(row) and row[idx] is not None else ""


def parse_strict_bool(value: str, field_name: str) -> bool:
    normalized = value.strip().upper()
    if normalized == "TRUE":
        return True
    if normalized == "FALSE":
        return False
    raise ValueError(f"{field_name} must explicitly be TRUE or FALSE (got '{value}')")


def extract_drive_file_id(url_or_id: str) -> str:
    raw = url_or_id.strip()
    if not raw:
        raise ValueError("Empty Drive link")
    if re.fullmatch(r"[A-Za-z0-9_-]{15,}", raw):
        return raw

    parsed = urlparse(raw)
    for pattern in (r"/file/d/([A-Za-z0-9_-]+)", r"/d/([A-Za-z0-9_-]+)"):
        match = re.search(pattern, parsed.path)
        if match:
            return match.group(1)

    qs = parse_qs(parsed.query)
    if "id" in qs and qs["id"]:
        return qs["id"][0]

    raise ValueError(f"Could not extract Drive file ID from URL: {raw}")


def parse_ist_to_utc_rfc3339(value: str, min_lead_minutes: int = 2) -> str:
    raw = value.strip()
    if not raw:
        raise ValueError("Post Date & Time (IST) is blank")

    cleaned = re.sub(r"\s+IST$", "", raw, flags=re.IGNORECASE).strip()
    dt_naive = None
    for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M", "%Y-%m-%dT%H:%M:%S"):
        try:
            dt_naive = datetime.strptime(cleaned, fmt)
            break
        except ValueError:
            continue

    if dt_naive is None:
        raise ValueError(
            f"Invalid IST timestamp '{raw}'. Use format 'YYYY-MM-DD HH:MM IST' (e.g. 2027-01-05 18:00 IST)."
        )

    dt_ist = dt_naive.replace(tzinfo=IST)
    dt_utc = dt_ist.astimezone(timezone.utc)
    now_utc = datetime.now(timezone.utc)
    if dt_utc < now_utc + timedelta(minutes=min_lead_minutes):
        raise ValueError(
            f"Scheduled time {raw} is in the past or less than {min_lead_minutes} min away; refusing to publish immediately."
        )
    return dt_utc.strftime("%Y-%m-%dT%H:%M:%SZ")


def sanitize_title(title: str) -> str:
    clean = title.strip()
    if not clean:
        raise ValueError("Video Title is blank")
    return clean[:MAX_TITLE_CHARS]


def sanitize_description(description: str) -> str:
    encoded = description.strip().encode("utf-8")
    if len(encoded) <= MAX_DESCRIPTION_BYTES:
        return description.strip()
    return encoded[:MAX_DESCRIPTION_BYTES].decode("utf-8", errors="ignore").strip()


def parse_tags(raw_tags: str) -> list[str]:
    if not raw_tags.strip():
        return []
    result: list[str] = []
    seen: set[str] = set()
    used_chars = 0
    for piece in raw_tags.split(","):
        tag = piece.strip().lstrip("#").strip()
        if not tag or tag.lower() in seen:
            continue
        cost = len(tag) + (1 if result else 0)
        if used_chars + cost > MAX_TAGS_CHARS:
            break
        result.append(tag)
        seen.add(tag.lower())
        used_chars += cost
    return result


def is_quota_exceeded(err: HttpError) -> bool:
    if getattr(err.resp, "status", None) != 403:
        return False
    try:
        payload = json.loads(err.content.decode("utf-8"))
        reasons = {item.get("reason", "") for item in payload.get("error", {}).get("errors", [])}
        return "quotaExceeded" in reasons or "dailyLimitExceeded" in reasons
    except Exception:
        return b"quotaExceeded" in (err.content or b"")


def build_credentials() -> Credentials:
    token_json_raw = os.getenv("GOOGLE_OAUTH_TOKEN_JSON", "").strip()
    if not token_json_raw:
        raise RuntimeError("Missing GOOGLE_OAUTH_TOKEN_JSON environment variable.")
    info = json.loads(token_json_raw)
    creds = Credentials.from_authorized_user_info(info, scopes=SCOPES)
    if not creds.valid:
        if creds.expired and creds.refresh_token:
            creds.refresh(Request())
        else:
            raise RuntimeError(
                "OAuth token is invalid or missing refresh_token. Re-run get_refresh_token.py "
                "and check Google Auth Platform -> Audience (External Testing tokens expire after 7 days)."
            )
    return creds


def load_playlist_map(sheets_svc: Any, spreadsheet_id: str) -> dict[str, str]:
    resp = (
        sheets_svc.spreadsheets()
        .values()
        .get(spreadsheetId=spreadsheet_id, range=f"'{CONFIG_SHEET}'!A2:B20")
        .execute()
    )
    mapping: dict[str, str] = {}
    for row in resp.get("values", []):
        name = get_cell(row, 0)
        playlist_id = get_cell(row, 1)
        if not name or name.lower() == "setting key":
            break
        if playlist_id:
            mapping[name] = playlist_id
    return mapping


def update_sheet_status(
    sheets_svc: Any,
    spreadsheet_id: str,
    row_num: int,
    status: str | None = None,
    video_id: str | None = None,
) -> None:
    data: list[dict[str, Any]] = []
    if status is not None:
        data.append({"range": f"'{QUEUE_SHEET}'!P{row_num}", "values": [[status]]})
    if video_id is not None:
        data.append({"range": f"'{QUEUE_SHEET}'!R{row_num}", "values": [[video_id]]})
    if data:
        sheets_svc.spreadsheets().values().batchUpdate(
            spreadsheetId=spreadsheet_id,
            body={"valueInputOption": "RAW", "data": data},
        ).execute()


def download_drive_file(drive_svc: Any, file_id: str, dest_dir: Path, fallback_name: str) -> tuple[Path, str]:
    meta = drive_svc.files().get(fileId=file_id, fields="name,mimeType,size", supportsAllDrives=True).execute()
    file_name = meta.get("name") or fallback_name
    mime_type = meta.get("mimeType") or mimetypes.guess_type(file_name)[0] or "application/octet-stream"
    if mime_type.startswith("application/vnd.google-apps."):
        raise ValueError(f"Drive item '{file_name}' is a Google Workspace file, not a media file ({mime_type}).")

    safe_name = re.sub(r"[^A-Za-z0-9._-]+", "_", file_name)
    out_path = dest_dir / safe_name

    request = drive_svc.files().get_media(fileId=file_id, supportsAllDrives=True)
    with io.FileIO(out_path, "wb") as fh:
        downloader = MediaIoBaseDownload(fh, request, chunksize=8 * 1024 * 1024)
        done = False
        while not done:
            _, done = downloader.next_chunk()

    return out_path, mime_type


def upload_video_resumable(
    youtube_svc: Any,
    video_path: Path,
    mime_type: str,
    body: dict[str, Any],
) -> dict[str, Any]:
    media = MediaFileUpload(
        str(video_path),
        mimetype=mime_type if mime_type.startswith("video/") else "video/mp4",
        chunksize=8 * 1024 * 1024,
        resumable=True,
    )
    request = youtube_svc.videos().insert(
        part="snippet,status,paidProductPlacementDetails",
        body=body,
        media_body=media,
    )

    response = None
    attempt = 0
    while response is None:
        try:
            _, response = request.next_chunk()
        except HttpError as err:
            if is_quota_exceeded(err):
                raise
            if getattr(err.resp, "status", None) in RETRYABLE_HTTP_STATUS and attempt < 8:
                attempt += 1
                sleep_s = min(60, 2 ** attempt)
                print(f"Transient HTTP {err.resp.status}; retrying chunk in {sleep_s}s (attempt {attempt}/8)...")
                time.sleep(sleep_s)
                continue
            raise
    return response


def wait_for_processing(youtube_svc: Any, video_id: str, max_attempts: int = 20, interval_s: int = 15) -> bool:
    for attempt in range(1, max_attempts + 1):
        resp = youtube_svc.videos().list(part="status,processingDetails", id=video_id).execute()
        items = resp.get("items", [])
        if not items:
            time.sleep(interval_s)
            continue
        item = items[0]
        upload_status = item.get("status", {}).get("uploadStatus", "")
        proc_status = item.get("processingDetails", {}).get("processingStatus", "")
        print(f"  Processing check {attempt}/{max_attempts}: uploadStatus={upload_status}, processingStatus={proc_status}")
        if proc_status == "succeeded" or upload_status == "processed":
            return True
        if upload_status in {"failed", "rejected", "deleted"} or proc_status in {"failed", "terminated"}:
            return False
        time.sleep(interval_s)
    return False


def set_custom_thumbnail(youtube_svc: Any, video_id: str, cover_path: Path, mime_type: str) -> None:
    size_bytes = cover_path.stat().st_size
    if size_bytes > MAX_THUMBNAIL_BYTES:
        raise ValueError(f"Thumbnail exceeds 50 MB limit ({size_bytes} bytes).")

    ext = cover_path.suffix.lower()
    if mime_type not in {"image/jpeg", "image/png"}:
        mime_type = "image/png" if ext == ".png" else "image/jpeg"

    youtube_svc.thumbnails().set(
        videoId=video_id,
        media_body=MediaFileUpload(str(cover_path), mimetype=mime_type, resumable=False),
    ).execute()


def main() -> int:
    spreadsheet_id = os.getenv("SPREADSHEET_ID", "").strip()
    if not spreadsheet_id:
        raise RuntimeError("Missing SPREADSHEET_ID environment variable.")

    dry_run = env_bool("DRY_RUN", False) or ("--dry-run" in sys.argv)
    max_uploads = max(1, int(os.getenv("MAX_UPLOADS_PER_RUN", "3")))
    category_id = os.getenv("DEFAULT_CATEGORY_ID", "27").strip() or "27"  # 27 = Education
    default_lang = os.getenv("DEFAULT_LANGUAGE", "").strip()

    creds = build_credentials()
    sheets_svc = build("sheets", "v4", credentials=creds, cache_discovery=False)
    drive_svc = build("drive", "v3", credentials=creds, cache_discovery=False)
    youtube_svc = build("youtube", "v3", credentials=creds, cache_discovery=False)

    playlist_map = load_playlist_map(sheets_svc, spreadsheet_id)
    queue_resp = (
        sheets_svc.spreadsheets()
        .values()
        .get(spreadsheetId=spreadsheet_id, range=f"'{QUEUE_SHEET}'!A2:R500")
        .execute()
    )
    rows = queue_resp.get("values", [])

    append_summary(f"### @rikobiz Uploader Run ({'DRY RUN' if dry_run else 'LIVE'})")
    uploaded_count = 0
    had_errors = False

    for idx, row in enumerate(rows):
        row_num = idx + 2
        episode_id = get_cell(row, COL_EPISODE_ID) or f"ROW-{row_num}"
        fmt = get_cell(row, COL_FORMAT)
        yt_status = get_cell(row, COL_YT_STATUS)
        existing_video_id = get_cell(row, COL_YT_VIDEO_ID)

        if yt_status != "Ready for Upload":
            continue
        if fmt == "IG Reel Only":
            print(f"[{episode_id}] Skipping (Format = IG Reel Only)")
            continue
        if existing_video_id and not existing_video_id.startswith("ERROR:"):
            print(f"[{episode_id}] Skipping (already has YouTube Video ID: {existing_video_id})")
            continue
        if not dry_run and uploaded_count >= max_uploads:
            append_summary(f"- Reached MAX_UPLOADS_PER_RUN={max_uploads}; remaining rows will run next cycle.")
            break

        try:
            title = sanitize_title(get_cell(row, COL_TITLE))
            description = sanitize_description(get_cell(row, COL_DESCRIPTION))
            tags = parse_tags(get_cell(row, COL_TAGS))
            publish_at = parse_ist_to_utc_rfc3339(get_cell(row, COL_POST_TIME_IST))
            ai_disclosure = parse_strict_bool(get_cell(row, COL_AI_DISCLOSURE), "AI Disclosure (Col L)")
            paid_promo = parse_strict_bool(get_cell(row, COL_PAID_PROMO), "Paid Promo (Col M)")
            video_file_id = extract_drive_file_id(get_cell(row, COL_DRIVE_VIDEO_LINK))
            cover_link = get_cell(row, COL_DRIVE_COVER_LINK)
            cover_file_id = extract_drive_file_id(cover_link) if cover_link else None
            playlist_name = get_cell(row, COL_PLAYLIST_NAME)
            playlist_id = playlist_map.get(playlist_name, "")
            video_fallback = get_cell(row, COL_VIDEO_FILENAME) or f"{episode_id}.mp4"
            cover_fallback = get_cell(row, COL_COVER_FILENAME) or f"{episode_id}.png"
        except ValueError as val_err:
            had_errors = True
            msg = f"ERROR: {val_err}"
            append_summary(f"- **{episode_id}** (Row {row_num}) validation failed: {val_err}")
            if not dry_run:
                update_sheet_status(sheets_svc, spreadsheet_id, row_num, status="Error", video_id=msg)
            continue

        snippet: dict[str, Any] = {
            "title": title,
            "description": description,
            "tags": tags,
            "categoryId": category_id,
        }
        if default_lang:
            snippet["defaultLanguage"] = default_lang

        payload_body = {
            "snippet": snippet,
            "status": {
                "privacyStatus": "private",
                "publishAt": publish_at,
                "containsSyntheticMedia": ai_disclosure,
                "selfDeclaredMadeForKids": False,
            },
            "paidProductPlacementDetails": {
                "hasPaidProductPlacement": paid_promo,
            },
        }

        if dry_run:
            append_summary(
                f"- **[DRY RUN] {episode_id}** valid — `{title}` | `publishAt={publish_at}` | "
                f"`AI={ai_disclosure}` | `PaidPromo={paid_promo}` | "
                f"`Cover={'YES' if cover_file_id else 'NO'}` | "
                f"`Playlist={playlist_name + (' (ID set)' if playlist_id else ' (ID missing in Config)')}`"
            )
            uploaded_count += 1
            continue

        video_id = None
        try:
            with tempfile.TemporaryDirectory(prefix=f"rikobiz_{episode_id}_") as tmp_dir:
                tmp_path = Path(tmp_dir)
                print(f"[{episode_id}] Downloading video from Drive...")
                video_path, video_mime = download_drive_file(drive_svc, video_file_id, tmp_path, video_fallback)

                print(f"[{episode_id}] Uploading to YouTube (private + publishAt={publish_at})...")
                insert_resp = upload_video_resumable(youtube_svc, video_path, video_mime, payload_body)
                video_id = insert_resp["id"]
                actual_privacy = insert_resp.get("status", {}).get("privacyStatus", "unknown")

                # Write Video ID immediately so retries never create duplicate uploads
                update_sheet_status(sheets_svc, spreadsheet_id, row_num, video_id=video_id)
                print(f"[{episode_id}] Uploaded video_id={video_id} (privacyStatus={actual_privacy})")
                if actual_privacy != "private":
                    append_summary(
                        f"- Warning: **{episode_id}** returned `privacyStatus={actual_privacy}` (expected `private`)."
                    )

                warnings: list[str] = []
                if cover_file_id:
                    try:
                        print(f"[{episode_id}] Downloading cover & waiting for processing before thumbnails.set...")
                        cover_path, cover_mime = download_drive_file(drive_svc, cover_file_id, tmp_path, cover_fallback)
                        if wait_for_processing(youtube_svc, video_id):
                            set_custom_thumbnail(youtube_svc, video_id, cover_path, cover_mime)
                            print(f"[{episode_id}] Custom thumbnail applied.")
                        else:
                            warnings.append("processing incomplete/failed; thumbnail skipped")
                    except HttpError as thumb_err:
                        if is_quota_exceeded(thumb_err):
                            raise
                        warnings.append(f"thumbnail HTTP {thumb_err.resp.status}")
                    except Exception as thumb_ex:
                        warnings.append(f"thumbnail error: {thumb_ex}")

                if playlist_name and playlist_id:
                    try:
                        youtube_svc.playlistItems().insert(
                            part="snippet",
                            body={
                                "snippet": {
                                    "playlistId": playlist_id,
                                    "resourceId": {"kind": "youtube#video", "videoId": video_id},
                                }
                            },
                        ).execute()
                        print(f"[{episode_id}] Added to playlist '{playlist_name}'.")
                    except HttpError as pl_err:
                        if is_quota_exceeded(pl_err):
                            raise
                        warnings.append(f"playlist HTTP {pl_err.resp.status}")
                elif playlist_name and not playlist_id:
                    warnings.append(f"playlist ID missing in '{CONFIG_SHEET}' for '{playlist_name}'")

                update_sheet_status(sheets_svc, spreadsheet_id, row_num, status="Scheduled", video_id=video_id)
                uploaded_count += 1
                warn_note = f" (notes: {'; '.join(warnings)})" if warnings else ""
                append_summary(f"- **{episode_id}** scheduled at `{publish_at}` (`{video_id}`){warn_note}")

        except HttpError as api_err:
            had_errors = True
            if is_quota_exceeded(api_err):
                append_summary(
                    f"- **STOPPED** at **{episode_id}**: HTTP 403 `quotaExceeded` (YouTube quota resets at midnight Pacific Time)."
                )
                if video_id:
                    update_sheet_status(sheets_svc, spreadsheet_id, row_num, status="Scheduled", video_id=video_id)
                break
            err_msg = f"ERROR: HTTP {api_err.resp.status} during upload"
            append_summary(f"- **{episode_id}** failed: {err_msg}")
            if not video_id:
                update_sheet_status(sheets_svc, spreadsheet_id, row_num, status="Error", video_id=err_msg)
        except Exception as ex:
            had_errors = True
            err_msg = f"ERROR: {str(ex)[:140]}"
            append_summary(f"- **{episode_id}** failed: {ex}")
            if not video_id:
                update_sheet_status(sheets_svc, spreadsheet_id, row_num, status="Error", video_id=err_msg)

    if uploaded_count == 0 and not had_errors:
        append_summary("- No rows found with `YouTube Status = Ready for Upload`.")
    return 1 if had_errors and uploaded_count == 0 else 0


if __name__ == "__main__":
    sys.exit(main())
