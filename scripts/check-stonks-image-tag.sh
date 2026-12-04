#!/bin/sh
set -eu

package=$1
tag=$2
base_digest=${3:-}
image="ghcr.io/$GITHUB_REPOSITORY_OWNER/$package"

# A package may not exist yet. Do not treat an auth or network failure as a
# missing tag, since publishing in that case could move an existing release.
if ! versions=$(gh api --paginate "/users/$GITHUB_REPOSITORY_OWNER/packages/container/$package/versions?per_page=100" 2>&1); then
    case "$versions" in
        *'(HTTP 404)') exit 0 ;;
        *) printf '%s\n' "$versions" >&2; exit 1 ;;
    esac
fi

digest=$(printf '%s\n' "$versions" | jq -rs --arg tag "$tag" '
    [.[][] | select(.metadata.container.tags | index($tag)) | .name]
    | if length == 0 then ""
      elif length == 1 and (.[0] | test("^sha256:[0-9a-f]{64}$")) then .[0]
      else error("Expected exactly one manifest digest for the release tag")
      end
')
[ -n "$digest" ] || exit 0

# Re-runs may reuse a published image, but may never replace one.
labels=$(docker buildx imagetools inspect "$image@$digest" --format '{{json .Image.Config.Labels}}')
if ! printf '%s\n' "$labels" | jq -e --arg sha "$GITHUB_SHA" --arg base "$base_digest" '
    .["org.opencontainers.image.revision"] == $sha and
    (.["io.stonks.builder.digest"] // "") == $base
' >/dev/null; then
    printf 'Refusing to replace %s:%s (%s): revision or builder digest differs.\n' "$image" "$tag" "$digest" >&2
    exit 1
fi
printf 'Reusing %s:%s@%s\n' "$image" "$tag" "$digest"
printf 'digest=%s\n' "$digest" >> "$GITHUB_OUTPUT"
