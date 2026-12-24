# keyed

Turns each input `key=value` into an output named `entry`, keyed by `key`, whose
payload is `value`. `key=` gives an empty payload. An input without `=` gives
nothing. It keeps no state. Tests of views (`felixd run --view entry`) use it.
