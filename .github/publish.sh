#!/usr/bin/env bash
set -euo pipefail
while read -r id version; do
  dir="plugins/$id"
  name=$(jq -er '.name' "$dir/manifest.json")
  notes="$dir/CHANGELOG/$version.md"
  tag="$id-v$version"
  asset="$id-$version.zip"
  zip="$RUNNER_TEMP/bundles/$asset"
  if ! gh release view "$tag" >/dev/null 2>&1; then
    flags=()
    if [[ "${version%%+*}" == *-* ]]; then flags+=(--prerelease); fi
    gh release create "$tag" "$zip" --target "$GITHUB_SHA" --title "$name $version" --notes-file "$notes" "${flags[@]}"
  fi
  # A retry must never overwrite a released asset or index different bytes.
  gh release download "$tag" --pattern "$asset" --dir "$RUNNER_TEMP/published"
  cmp "$zip" "$RUNNER_TEMP/published/$asset"
  url="https://github.com/$GITHUB_REPOSITORY/releases/download/$tag/$asset"
  "$RUNNER_TEMP/mkrepo" add -index index.json -zip "$zip" -url "$url" -changelog "$(cat "$notes")"
done < "${RUNNER_TEMP:?}/pending"
