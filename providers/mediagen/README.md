# Media generation endpoints

Runtime selects an endpoint from the configured `media.image`, `media.audio` or `media.video` role. Set `base_url` to the API prefix, including `/v1` where applicable. The development, production example and offline configurations in [deploy/configs](../../deploy/configs) show all three roles.

| Protocol | Request and result |
| --- | --- |
| `openai-images` | `POST /images/generations` accepts JSON. `POST /images/edits` uploads authorized artifact bytes as multipart files. Size and quality pass to the chosen model. An aspect ratio selects dimensions when no explicit size is given. The response contains one `data` entry with `b64_json` or `url`. The adapter decodes base64 as the artifact store reads. |
| `openai-speech` | `POST /audio/speech` sends the text, model, configured voice and `response_format=mp3`. The adapter streams the audio response. |
| `async-video` | `POST /videos` sends JSON containing the prompt, model, optional size, seconds as a string and an optional reference image as a data URL. It returns an opaque `id`. Subsequent requests to `GET /videos/{id}` must echo that ID. States such as `queued` and `in_progress` keep the job pending. A completed job supplies an optional signed `url` or serves its MP4 at `GET /videos/{id}/content`. Failed, canceled and expired jobs are terminal. |
| `media-mock` | The offline fixture generates a PNG, WAV or playable H.264 MP4. Another process can poll the same deterministic video ID. |

Every billable request carries the durable operation ID as its `Idempotency-Key`. Enabling `async-video` requires `media_idempotent: true` in the endpoint configuration. Set this only after the remote gateway guarantees that replaying a key, including concurrent submissions and a lost first reply, attaches to the original job. Keep the endpoint name and backing job namespace stable while jobs are outstanding. Runtime pins all subsequent polling and content reads to that endpoint.

For URL results, list the exact HTTPS origins in `media_download_origins`. The download client uses system trust roots, checks every DNS answer and connects only to a validated public address. It sends no model credentials or cookies and rejects redirects. An internal gateway can serve binary content on the configured video content route or return base64 image data. Output limits are 16 MiB per image, 32 MiB per audio clip and 128 MiB per video. The per-endpoint timeout and concurrency limit cover the response stream.

The adapters follow these provider wire formats. [Image generation](https://developers.openai.com/api/reference/resources/images/methods/generate) · [Image edits](https://developers.openai.com/api/reference/resources/images/methods/edit) · [Speech](https://developers.openai.com/api/reference/resources/audio/subresources/speech/methods/create) · [Video jobs](https://developers.openai.com/api/reference/resources/videos/methods/create)
