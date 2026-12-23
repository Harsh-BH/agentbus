- **An integration's HTTP answer carries no guessed `Content-Type`.** A type
  other than `application/json` or `text/plain` is left out, as documented,
  where a turn could get `text/html` or `image/png` read from the body.
