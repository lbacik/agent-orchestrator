# The operator hold of the release acceptance gate (#78).
#
# The acceptance Project Profiles (../coding-agent/project-profile.yml,
# ../simple-coding-agent/profile.yml) run this before their real setup command
# (coding-agent's `bootstrap` in `check-readiness`, simple-coding-agent's
# `setup`), so a Worker that claimed its fixture issue stays in an Attempt
# in progress, before any model call, until the operator releases it:
#
#   docker exec <worker container> touch /tmp/acceptance-release
#
# Then every later task of that container runs at once. A reset creates
# fresh containers, so every scenario starts held again. With no release
# the hold gives up after the ceiling (first argument, in seconds) and
# fails, which fails the setup command: keep the ceiling below the engine's
# command timeout, so the hold, not the engine, decides how it ends.
#
# Run it as `sh hold.sh <seconds>`: simple-coding-agent gives profile
# commands only PATH=/bin:/usr/bin and the profile's own `env`.

release=/tmp/acceptance-release
ceiling=${1:-1200}
waited=0

echo "acceptance hold: waiting for ${release} (up to ${ceiling}s)"
while [ ! -e "$release" ]; do
    if [ "$waited" -ge "$ceiling" ]; then
        echo "acceptance hold: not released within ${ceiling}s" >&2
        exit 1
    fi
    sleep 5
    waited=$((waited + 5))
done
echo "acceptance hold: released after ${waited}s"
