# syntax=docker/dockerfile:1
#
# One acceptance coding-agent Worker image: coding-agent's reference
# deployment image (the `deployment` build context, wired in
# ../compose.yaml) with the acceptance Workflow Configuration, retargeted
# at one sandbox repository.
#
# ./workflow.yml replaces the reference one: the same `implement` Workflow,
# which parks each claimed task in a `check-readiness` step (#78), through
# ./project-profile.yml, which it supplies, and the `park` build context's
# park.sh (see ../README.md). The reference prompts/ and skill-policy.json
# stay. Then `target.repository` is set, the Workflow Configuration is
# validated, and the Skill Bundle is prepared and verified against the
# final roots, the same sequence coding-agent's own deployment build runs:
# the build, not the Worker's startup, fails on a mismatch.
FROM deployment

ARG TARGET_REPOSITORY

USER root
COPY workflow.yml project-profile.yml /etc/coding-agent/
COPY --from=park park.sh /etc/coding-agent/acceptance-park.sh
RUN chmod 0644 /etc/coding-agent/workflow.yml /etc/coding-agent/project-profile.yml \
      /etc/coding-agent/acceptance-park.sh \
    && test -n "${TARGET_REPOSITORY}" \
    && sed -i -E "s|^(  repository: ).*$|\1${TARGET_REPOSITORY}|" /etc/coding-agent/workflow.yml \
    && grep -qx "  repository: ${TARGET_REPOSITORY}" /etc/coding-agent/workflow.yml \
    && rm -rf /opt/coding-agent/skill-bundle /home/agent/.agents \
    && install -d -o agent -g agent /opt/coding-agent/skill-bundle

USER agent
RUN agent config validate --config /etc/coding-agent/workflow.yml \
    && agent prepare-skill-bundle --mode install \
      --config /etc/coding-agent/workflow.yml \
      --policy /etc/coding-agent/skill-policy.json \
      --bundle-dir /opt/coding-agent/skill-bundle \
      --home /home/agent \
    && agent verify-skill-bundle \
      --config /etc/coding-agent/workflow.yml \
      --policy /etc/coding-agent/skill-policy.json \
      --bundle-dir /opt/coding-agent/skill-bundle \
      --home /home/agent
