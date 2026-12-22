# @hookrelay/verify

Verify webhooks sent by [HookRelay](../../README.md). Zero dependencies, Node ≥ 18.

```ts
import { verify, WebhookVerificationError, DELIVERY_ID_HEADER } from '@hookrelay/verify';

// Express: use the RAW body, e.g. app.post('/hooks', express.raw({ type: '*/*' }), handler)
function handler(req, res) {
  try {
    verify(req.body, req.headers['hookrelay-signature'], process.env.HOOKRELAY_SECRET!);
  } catch (err) {
    if (err instanceof WebhookVerificationError) return res.status(400).send(err.code);
    throw err;
  }
  // Delivery is at-least-once: de-duplicate on the delivery id before side effects.
  const deliveryId = req.headers[DELIVERY_ID_HEADER];
  // ...
  res.sendStatus(204);
}
```

## Wire format

```
hookrelay-signature: t=1700000000,v1=<hex HMAC-SHA256(secret, "1700000000." + rawBody)>
```

* `t` is covered by the HMAC, so an attacker cannot refresh an old message's timestamp.
* Messages older (or further in the future) than `toleranceSeconds` (default 300) are rejected: replay protection.
* Several `v1=` entries may be present during secret rotation; any match is accepted. Pass an array of
  secrets to accept old and new on your side.
* Comparison uses `crypto.timingSafeEqual`.

## API

| Function | Purpose |
|---|---|
| `verify(body, header, secretOrSecrets, { toleranceSeconds?, now? })` | Throws `WebhookVerificationError` (`code`: `missing_header`, `malformed_header`, `timestamp_out_of_tolerance`, `signature_mismatch`); returns `{ timestamp }` |
| `isValid(...)` | Same arguments, returns a boolean |
| `sign(body, secretOrSecrets, timestamp?)` | Produce a header value (used by the server, handy in tests) |
