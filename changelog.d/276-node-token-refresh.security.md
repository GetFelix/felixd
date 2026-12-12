- `felixd agent --refresh-token-file` (`FELIXD_REFRESH_TOKEN_FILE`) refreshes the node token through
  the control plane before it expires and writes both new tokens back, refresh token first (#276). A
  node no longer needs a script on the machine to keep its 900 s token alive, and a machine can start
  with only a refresh token. New metrics `felixd_token_expiry_seconds` and
  `felixd_token_refreshes_total`.
