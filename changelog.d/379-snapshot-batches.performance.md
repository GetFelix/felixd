- A holder writes a snapshot a write's worth at a time as it plans it, and no longer
  encodes every chunk record before the first write, so it holds one copy of the state
  while writing instead of two (#379).
