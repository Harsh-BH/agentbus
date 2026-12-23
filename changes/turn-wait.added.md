- **Wait for a turn to end with one read.** `GET /api/v0/turns/{id}?wait=25`
  answers as soon as the turn ends, or after that many seconds (25 at most) with
  the turn as it stands. A script or an assistant calls it in a loop, with no
  sleeps of its own.
