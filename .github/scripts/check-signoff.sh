#!/usr/bin/env bash
set -euo pipefail

commits=$(git rev-list "$1..$2")
identity='^[^<>]+ <[^<>[:space:]]+@[^<>[:space:]]+>$'
for commit in $commits; do
    signer=$(git show -s --format='%cn <%ce>' "$commit")
    if [[ $signer == 'GitHub <noreply@github.com>' ]]; then
        # A local commit can copy GitHub's committer fields.
        verified=$(gh api "repos/$GITHUB_REPOSITORY/commits/$commit" \
            --jq '.committer.login == "web-flow" and .commit.verification.verified == true')
        if [[ $verified != true ]]; then
            echo "::error::Cannot verify GitHub web commit $commit."
            exit 1
        fi
        signer=$(git show -s --format='%an <%ae>' "$commit")
    fi

    # NUL separators keep continuation lines in the same trailer value.
    if ! [[ $signer =~ $identity ]] || ! git show -s \
        --format='format:%(trailers:key=Signed-off-by,valueonly,separator=%x00)' "$commit" |
        grep -Fxz -- "$signer" >/dev/null; then
        echo "::error::Missing matching Signed-off-by trailer in $commit. Use git commit -s -S."
        exit 1
    fi
done
