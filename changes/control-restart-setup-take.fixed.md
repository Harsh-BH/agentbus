- **A turn set up while control restarts goes on once control is back.** It
  ended failed ("control's record of this session could not be read"), and
  so did a session's next turn when the runner still held an earlier turn's
  end to send first. The setup now waits for control, through a proxy's 502
  too, and a stop meanwhile ends the turn as stopped.
- **A turn queued while control restarts starts within 5 s of control's
  return.** A runner whose takes failed while control was away waited up to
  30 s between them, so such a turn could start a minute after control
  stopped. The runner now tries again at most 5 s apart.
