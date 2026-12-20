- A spec may carry `owner`, the principal who owns the workload, at record level 7, and
  `felixd ps` names it (#380). Admission refuses a request that names one, since admission
  records who asked first; recording owners and refusing changes from anyone else come next.
