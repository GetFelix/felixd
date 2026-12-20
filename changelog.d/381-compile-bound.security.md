- A module is counted before it is compiled and refused, as `LoadError::TooMuchCode`, when it
  holds more than 8 MiB of function bodies or 100,000 functions, or one function declares more
  than 10,000 locals or nests blocks more than 10,000 deep (#381). That keeps the worst a module
  can cost the compiler to about 5 seconds and 600 MiB on one core, where wasmtime's own limits
  allow many times that. The bounds are counted, not timed, so every node and every replay
  refuses the same modules, and `felixd run` refuses one before anything is written.
