- A panic in felixd's own host code while `felixd check` or `felixd replay` runs a module now ends the command with an
  error (#379). It used to end the process with the panic.
