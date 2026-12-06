# Parks a claimed acceptance task until the operator releases it (#78).
#
# The acceptance profiles (../coding-agent/project-profile.yml,
# ../simple-coding-agent/profile.yml) run it before their real setup
# command, so the Worker stays in an Attempt in progress, before any model
# call, until /tmp/acceptance-release exists in its container: see "Parked
# tasks" in ../README.md.
#
# With no release it fails after the ceiling, in seconds, which fails the
# setup command. Keep the ceiling below the engine's command timeout, so
# the park, not the engine, decides how it ends.
#
# Run it as `sh park.sh <ceiling-seconds>`: simple-coding-agent gives
# profile commands only PATH=/bin:/usr/bin and the profile's own `env`.

release=/tmp/acceptance-release
ceiling=${1:?usage: sh park.sh <ceiling-seconds>}
waited=0

echo "acceptance park: waiting for ${release} (up to ${ceiling}s)"
while [ ! -e "$release" ]; do
    if [ "$waited" -ge "$ceiling" ]; then
        echo "acceptance park: not released within ${ceiling}s" >&2
        exit 1
    fi
    sleep 5
    waited=$((waited + 5))
done
echo "acceptance park: released after ${waited}s"
