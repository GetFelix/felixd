- A holder, a replay or a check that reaches several upgrades at once, with the inputs between
  them passed over, now switches through each module in turn instead of going straight to the
  last, so each new module restores the state of the one it replaces, as `felixd run` checked.
