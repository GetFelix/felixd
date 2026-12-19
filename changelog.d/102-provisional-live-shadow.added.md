- `felixd run --upgrade-at N --shadow-live K --provisional` writes the upgrade provisionally
  first, runs the live shadow, and confirms the upgrade when every input passes or withdraws it
  when one fails or the inputs do not arrive in time (#102). N can be the first input after the
  window, since no node runs it until the upgrade is settled. A spec another run writes meanwhile
  is never settled over: the run stops and says so.
