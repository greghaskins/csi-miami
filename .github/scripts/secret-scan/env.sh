# shellcheck shell=bash
# Sourced by every script here. The gitleaks config arrives in one of three
# forms, taken in gitleaks' own order of precedence:
#   GITLEAKS_CONFIG          a path to the TOML file (gitleaks reads it itself);
#   GITLEAKS_CONFIG_TOML     the TOML itself;
#   GITLEAKS_CONFIG_TOML_B64 the same TOML, base64 on one line, for settings
#                            that cannot hold a multi-line value.
# Whichever is used, GITLEAKS_CONFIG_TOML ends up holding the config text, so
# the scripts can inspect it. A GITLEAKS_CONFIG that is set but unreadable or
# empty stops the script rather than falling through: gitleaks would use that
# path over the others. With none set, the script stops too: gitleaks would
# otherwise fall back to its default rules silently.
if [[ -n "${GITLEAKS_CONFIG:-}" ]]; then
  if [[ ! -f "$GITLEAKS_CONFIG" || ! -r "$GITLEAKS_CONFIG" ]]; then
    echo "secret-scan: GITLEAKS_CONFIG is set but is not a readable file; the gitleaks config is required (README, Development)" >&2
    exit 1
  fi
  # Deliberately replaces any GITLEAKS_CONFIG_TOML from the environment:
  # gitleaks reads the file, so the file's text is what the scripts inspect.
  GITLEAKS_CONFIG_TOML=$(<"$GITLEAKS_CONFIG")
  if [[ -z "${GITLEAKS_CONFIG_TOML//[[:space:]]/}" ]]; then
    echo "secret-scan: GITLEAKS_CONFIG names an empty file; the gitleaks config is required (README, Development)" >&2
    exit 1
  fi
  export GITLEAKS_CONFIG_TOML
elif [[ -z "${GITLEAKS_CONFIG_TOML:-}" && -n "${GITLEAKS_CONFIG_TOML_B64:-}" ]]; then
  GITLEAKS_CONFIG_TOML=$(printf '%s' "$GITLEAKS_CONFIG_TOML_B64" | base64 -d 2>/dev/null) || GITLEAKS_CONFIG_TOML=""
  export GITLEAKS_CONFIG_TOML
fi
if [[ -z "${GITLEAKS_CONFIG_TOML:-}" ]]; then
  echo "secret-scan: none of GITLEAKS_CONFIG, GITLEAKS_CONFIG_TOML or GITLEAKS_CONFIG_TOML_B64 is set; the gitleaks config is required (README, Development)" >&2
  exit 1
fi
