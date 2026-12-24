- `felixd check` and `felixd replay` take `--workers off|on|required` (`FELIXD_WORKERS`),
  and with workers run each module they replay in a sandboxed worker process as an agent
  does, so a module replayed on a machine that holds an operator token cannot reach it. The
  reports are the same in both modes (#379).
