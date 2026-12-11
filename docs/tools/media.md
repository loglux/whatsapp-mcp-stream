# Media

## `send_media`

Send an image, video, document or audio file.

| Parameter | Type | Notes |
| --- | --- | --- |
| `recipient_jid` | string | Required. |
| `media_path` | string | A file on the server, e.g. `/app/files/report.pdf`. |
| `media_url` | string | A URL; the server downloads it. |
| `media_content` | string | Base64 data; needs `mime_type`, and `filename` is recommended. |
| `caption` | string | |
| `as_audio_message` | boolean | Send audio as a voice note (converted to Opus with ffmpeg if needed). |
| `reply_to` | string | Message id to quote, as in [`send_message`](messages.md#send_message). |
| `idempotency_key` | string | See [duplicate protection](../data-and-reliability.md#duplicate-protection). |
| `include_full_data` | boolean | Include the base64 data in the result. |

Give exactly one of `media_path`, `media_url` or `media_content`.

## `stage_media`

Saves a file to the server's media directory and returns `saved_path`, to use as `media_path` in `send_media`. Useful for a URL (downloaded once) or to send the same file to several chats. Takes `media_url`, or `media_content` with `mime_type` and `filename`.

## `download_media`

| Parameter | Type | Default | Notes |
| --- | --- | --- | --- |
| `message_id` | string | required | A message with media. |
| `include_full_data` | boolean | `false` | Return base64 data. |
| `save_to_disk` | boolean | `false` | Save under the media directory and return the path. |

## Local files

The `./files/` directory on the host is mounted at `/app/files`. Drop a file there and send it with `media_path: /app/files/<name>`; no restart needed. `media_path` only accepts files inside the media folder or this folder; `media_url` only accepts public `http(s)` addresses (see [Security](../security.md)).

## Upload API

Multipart (recommended for large files):

```bash
curl -X POST http://localhost:3003/api/upload-multipart -F "file=@/path/to/photo.jpg"
```

Base64 JSON:

```bash
curl -X POST http://localhost:3003/api/upload \
  -H "Content-Type: application/json" \
  -d '{"filename": "photo.jpg", "mime_type": "image/jpeg", "data": "<base64>"}'
```

Both return `url` and, if `media_public_base_url` is set, `publicUrl`. If `require_upload_token` is on, send the token as `x-upload-token: <token>` or `Authorization: Bearer <token>`.

## Automatic download

With `auto_download_media` on (admin UI or `AUTO_DOWNLOAD_MEDIA=1`), incoming media is downloaded through a bounded queue; see [Configuration](../configuration.md#media-and-uploads).
