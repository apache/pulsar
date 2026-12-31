/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

const DEFAULT_READY_TO_TEST_LABEL = 'ready-to-test';
const DEFAULT_TRUNK_BRANCHES = 'master,branch-*,pulsar-*';
const DEFAULT_REQUIRED_APPROVALS = 2;

// GitHub stacked pull requests: https://docs.github.com/en/pull-requests/how-tos/stacked-pull-requests
// The entries keep their position when a pull request of the stack is merged, so the bottom of the
// stack is the lowest entry which is still open, not necessarily the entry at position 1.
const STACK_QUERY = `
  query($owner: String!, $repo: String!, $number: Int!) {
    repository(owner: $owner, name: $repo) {
      pullRequest(number: $number) {
        stackEntry {
          position
        }
        stack {
          number
          size
          baseRefName
          entries(first: 100) {
            nodes {
              position
              pullRequest {
                number
                url
                state
              }
            }
          }
        }
      }
    }
  }`;

// The latest approving, change requesting or dismissed review of each reviewer with write access
const REVIEWS_QUERY = `
  query($owner: String!, $repo: String!, $number: Int!) {
    repository(owner: $owner, name: $repo) {
      pullRequest(number: $number) {
        latestOpinionatedReviews(first: 100, writersOnly: true) {
          nodes {
            state
            author {
              login
            }
          }
        }
      }
    }
  }`;

const REVIEW_THREADS_QUERY = `
  query($owner: String!, $repo: String!, $number: Int!, $cursor: String) {
    repository(owner: $owner, name: $repo) {
      pullRequest(number: $number) {
        reviewThreads(first: 50, after: $cursor) {
          pageInfo {
            hasNextPage
            endCursor
          }
          nodes {
            isResolved
            comments(first: 100) {
              nodes {
                url
                author {
                  login
                }
                pullRequestReview {
                  authorCanPushToRepository
                }
              }
            }
          }
        }
      }
    }
  }`;

/**
 * Normalizes a login for comparisons. The REST API and the GitHub UI add a [bot] suffix to the login of
 * a GitHub App, the GraphQL API doesn't.
 */
function normalizeLogin(login) {
  return (login || '').toLowerCase().replace(/\[bot]$/, '');
}

/**
 * Resolves the state of the committer reviews: the number of approvals, the number of reviewers who
 * request changes and the links to the committer comments in unresolved review threads. Approvals of
 * the ignored approvers aren't counted. Comments made by the pull request author aren't review
 * feedback, so they are ignored.
 */
async function resolveReviews({ github, owner, repo, number, author, config }) {
  const response = await github.graphql(REVIEWS_QUERY, { owner, repo, number });
  const reviews = response.repository.pullRequest.latestOpinionatedReviews.nodes;
  const openComments = [];
  let cursor = null;
  while (config.checkUnresolvedComments) {
    const page = await github.graphql(REVIEW_THREADS_QUERY, { owner, repo, number, cursor });
    const threads = page.repository.pullRequest.reviewThreads;
    for (const thread of threads.nodes.filter(node => !node.isResolved)) {
      const comment = thread.comments.nodes.find(node =>
        node.pullRequestReview?.authorCanPushToRepository && node.author?.login !== author);
      if (comment) {
        openComments.push(comment.url);
      }
    }
    if (!threads.pageInfo.hasNextPage) {
      break;
    }
    cursor = threads.pageInfo.endCursor;
  }
  return {
    approvals: reviews.filter(review => review.state === 'APPROVED'
      && !config.ignoredApprovers.includes(normalizeLogin(review.author?.login))).length,
    changesRequested: reviews.filter(review => review.state === 'CHANGES_REQUESTED').length,
    openComments
  };
}

function parsePatterns(value) {
  return (value || '').split(/[\s,]+/).filter(pattern => pattern.length > 0);
}

// An invalid value falls back to the default instead of failing the CI of all pull requests.
function parseBoolean({ core, name, value, defaultValue }) {
  const normalized = (value || '').trim().toLowerCase();
  if (normalized === 'true' || normalized === 'false') {
    return normalized === 'true';
  }
  if (normalized !== '') {
    core.warning(`Invalid value '${value}' for ${name}, using the default ${defaultValue}.`);
  }
  return defaultValue;
}

function parseCount({ core, name, value, defaultValue }) {
  const normalized = (value || '').trim();
  if (/^\d+$/.test(normalized)) {
    return Number(normalized);
  }
  if (normalized !== '') {
    core.warning(`Invalid value '${value}' for ${name}, using the default ${defaultValue}.`);
  }
  return defaultValue;
}

function readConfig(core) {
  return {
    label: process.env.READY_TO_TEST_LABEL || DEFAULT_READY_TO_TEST_LABEL,
    trunkBranches: parsePatterns(process.env.TRUNK_BRANCHES || DEFAULT_TRUNK_BRANCHES),
    enforceReadyToTest: parseBoolean({
      core, name: 'enforce-ready-to-test', value: process.env.ENFORCE_READY_TO_TEST, defaultValue: true
    }),
    requiredApprovals: parseCount({
      core, name: 'required-approvals', value: process.env.REQUIRED_APPROVALS,
      defaultValue: DEFAULT_REQUIRED_APPROVALS
    }),
    ignoredApprovers: parsePatterns(process.env.IGNORED_APPROVERS).map(normalizeLogin),
    checkUnresolvedComments: parseBoolean({
      core, name: 'check-unresolved-comments', value: process.env.CHECK_UNRESOLVED_COMMENTS,
      defaultValue: true
    })
  };
}

function matchesAnyPattern(branch, patterns) {
  return patterns.some(pattern => {
    const regex = new RegExp(`^${pattern.split('*').map(escapeRegExp).join('.*')}$`);
    return regex.test(branch);
  });
}

function escapeRegExp(value) {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

/**
 * Resolves the place of the pull request within a GitHub stack.
 * The stack fields aren't available in all GitHub deployments, in that case `available` is false and
 * the caller falls back to inspecting the base branch of the pull request.
 */
async function resolveStack({ github, core, owner, repo, number, baseRef }) {
  let response;
  try {
    response = await github.graphql(STACK_QUERY, { owner, repo, number });
  } catch (error) {
    core.warning(`Couldn't resolve GitHub stack information for #${number}: ${error.message}`);
    return { available: false };
  }
  const stack = response?.repository?.pullRequest?.stack;
  if (!stack) {
    return { available: true, inStack: false };
  }
  const entries = (stack.entries?.nodes || []).filter(entry => entry?.pullRequest);
  const openEntries = entries.filter(entry => entry.pullRequest.state === 'OPEN');
  const bottomEntry = openEntries.reduce(
    (bottom, entry) => (bottom == null || entry.position < bottom.position ? entry : bottom), null);
  const position = response.repository.pullRequest.stackEntry?.position;
  // The pull request is at the bottom of the stack when every pull request below it has been merged
  // or closed. When such a pull request is merged, GitHub retargets the one above it to the branch
  // that was merged into, so targeting the trunk branch of the stack means the same thing. Either
  // condition is enough: the retargeting and the stack entries aren't necessarily updated at once.
  const isLowestOpen = position != null
    ? !entries.some(entry => entry.position < position && entry.pullRequest.state === 'OPEN')
    : bottomEntry?.pullRequest?.number === number;
  return {
    available: true,
    inStack: true,
    isBottom: isLowestOpen || baseRef === stack.baseRefName,
    position,
    number: stack.number,
    size: stack.size,
    trunkBranch: stack.baseRefName,
    bottomPullRequest: bottomEntry?.pullRequest
  };
}

function renderPolicy({ label, enforceReadyToTest, requiredApprovals }) {
  if (!enforceReadyToTest) {
    return `CI in apache/pulsar is reserved for pull requests that are ready to be tested:
draft pull requests, and the pull requests of a stack above the bottom one, are expected to be tested`;
  }
  const approvals = requiredApprovals > 0 ? `at least ${requiredApprovals} committer approval(s) and ` : '';
  return `CI in apache/pulsar is reserved for pull requests that have the \`${label}\`
label, or ${approvals}no unaddressed committer feedback. Without the label, the
pull request also can't be a draft or stacked on top of another open pull request. Until then, pull requests
are expected to be tested`;
}

function renderSummary({ pullRequestUrl, blockers, config }) {
  const { label, enforceReadyToTest, requiredApprovals } = config;
  const mergeNote = enforceReadyToTest && requiredApprovals > 0
    ? ` Merging into \`master\` requires that this CI passes, so a pull request that is ready to be merged `
      + `with fewer than ${requiredApprovals} committer approval(s) needs the label too.`
    : '';
  const steps = [
    ...blockers.map(blocker => blocker.remedy),
    `Test the change in your own fork in the meantime. The full CI pipeline runs in a fork without `
      + `maintainer approval and GitHub Actions provides separate quota for it. See the `
      + `[Personal CI documentation](https://pulsar.apache.org/contribute/personal-ci/) for enabling `
      + `it: push the branch to your fork and let the CI run against the pull request opened in your `
      + `own fork. Add the link to that pull request to the description of ${pullRequestUrl} so that `
      + `reviewers can verify that the tests pass. As the pull request author, you are responsible for `
      + `following up on test failures. Please report any flaky tests as new issues at `
      + `https://github.com/apache/pulsar/issues after checking that the flaky test isn't already `
      + `reported.`,
    `An Apache Pulsar committer can add the \`${label}\` label to ${pullRequestUrl} to run the CI in `
      + `apache/pulsar regardless of the checks above.${mergeNote}`,
    `This workflow doesn't restart on its own when the pull request is approved or marked as ready `
      + `for review, when review feedback is resolved, when the \`${label}\` label is added or when `
      + `the pull request below this one in a stack is merged. Once the checks above are addressed, `
      + `start a new run by pushing to the branch, by adding a "/pulsarbot rerun" comment to the pull `
      + `request, or by re-running the failed jobs in the GitHub Actions UI. A re-run tests the same merge `
      + `commit as this run, and GitHub doesn't allow re-running a workflow run that is older than 30 days. `
      + `When the base branch has moved a lot or the run is too old, merge the latest changes of the base `
      + `branch into the pull request branch and push it instead.`
  ];
  return `
## Pulsar CI didn't run for this pull request

The apache/pulsar CI based on GitHub Actions has constrained resources and quota which are shared by
all contributors, so ${renderPolicy(config)}
with [Personal CI](https://pulsar.apache.org/contribute/personal-ci/) in the contributor's own fork.

### Why this run was stopped

${blockers.map(blocker => `- ${blocker.reason}`).join('\n')}

### How to proceed

${steps.map((step, index) => `${index + 1}. ${step}`).join('\n')}

If you have any trouble you can get support in multiple ways:
* by sending email to the [dev mailing list](mailto:dev@pulsar.apache.org) ([subscribe](mailto:dev-subscribe@pulsar.apache.org))
* on the [#dev channel on Pulsar Slack](https://apache-pulsar.slack.com/channels/dev) ([join](https://pulsar.apache.org/community#section-discussions))
* in apache/pulsar [GitHub discussions Q&A](https://github.com/apache/pulsar/discussions/categories/q-a)
`;
}

/**
 * Finds the reasons why the reviews don't make the pull request ready for testing without the label.
 * Approvals replace the label, but unlike the label they don't override the draft and stack checks.
 * A failing query fails the check, which can be re-run.
 */
async function findReviewBlockers({ github, core, owner, repo, number, pullRequest, config }) {
  const { label, requiredApprovals } = config;
  const blockers = [];
  const { approvals, changesRequested, openComments } = await resolveReviews(
    { github, owner, repo, number, author: pullRequest.user?.login, config });
  const openCommentsText = config.checkUnresolvedComments
    ? `${openComments.length} unresolved review thread(s) with committer comments`
    : 'the unresolved comments check disabled';
  core.info(`#${number} has ${approvals} of the ${requiredApprovals} required committer approvals, `
    + `${changesRequested} committer(s) requesting changes and ${openCommentsText}.`);
  if (approvals < requiredApprovals) {
    blockers.push({
      reason: `The pull request doesn't have the \`${label}\` label and it has ${approvals} of the `
        + `${requiredApprovals} committer approval(s) required without the label.`,
      remedy: `Get the pull request reviewed and approved by at least ${requiredApprovals} committer(s).`
    });
  }
  if (changesRequested > 0) {
    blockers.push({
      reason: `Changes have been requested by ${changesRequested} committer(s).`,
      remedy: 'Address the requested changes and ask the reviewers who requested them for a new review.'
    });
  }
  if (openComments.length > 0) {
    const links = openComments.slice(0, 10).map((url, index) => `[${index + 1}](${url})`).join(', ');
    const more = openComments.length > 10 ? ', ...' : '';
    blockers.push({
      reason: `There are ${openComments.length} unresolved review thread(s) with committer comments: `
        + `${links}${more}.`,
      remedy: 'Address the review comments and resolve the review threads.'
    });
  }
  return blockers;
}

module.exports = async ({ github, context, core }) => {
  const eventPullRequest = context.payload.pull_request;
  if (!eventPullRequest) {
    core.info(`The '${context.eventName}' event isn't a pull request event, skipping the check.`);
    return;
  }
  const { owner, repo } = context.repo;
  const number = eventPullRequest.number;
  const config = readConfig(core);
  const { label, trunkBranches } = config;

  // The event payload is a snapshot of the pull request from the time the workflow run was triggered.
  // Refresh the state so that re-running the workflow picks up changes made after that, such as
  // adding the label or marking the pull request as ready for review.
  const { data: pullRequest } = await github.rest.pulls.get({ owner, repo, pull_number: number });

  if ((pullRequest.labels || []).some(prLabel => prLabel.name === label)) {
    core.info(`Found the '${label}' label on #${number}.`);
    return;
  }
  core.info(`There is no '${label}' label on #${number}.`);

  // Each blocker explains why the CI didn't run and what to do about it. The remedies are rendered as
  // the first steps of the instructions so that they match the checks which actually failed.
  const stackRemedy = 'Wait for this pull request to reach the bottom of the stack: once the pull '
    + 'requests below it have been merged or closed, it becomes the lowest open pull request of the '
    + 'stack and its CI runs in apache/pulsar.';
  const blockers = [];

  if (config.enforceReadyToTest) {
    blockers.push(...await findReviewBlockers({ github, core, owner, repo, number, pullRequest, config }));
  } else {
    core.info('The ready-to-test enforcement is disabled, skipping the review checks.');
  }
  if (pullRequest.draft) {
    blockers.push({
      reason: 'The pull request is a **draft**, so it isn\'t ready to be reviewed and tested yet.',
      remedy: 'Mark the pull request as ready for review once it is ready to be tested and reviewed.'
    });
  }

  const stack = await resolveStack({ github, core, owner, repo, number, baseRef: pullRequest.base.ref });
  if (stack.available && stack.inStack) {
    const positionText = stack.position != null
      ? `entry ${stack.position} of ${stack.size} in stack #${stack.number}`
      : `part of stack #${stack.number}`;
    core.info(`#${number} is ${positionText}. At the bottom of the stack: ${stack.isBottom}.`);
    if (!stack.isBottom) {
      const bottom = stack.bottomPullRequest;
      const bottomLink = bottom ? ` ([#${bottom.number}](${bottom.url}))` : '';
      blockers.push({
        reason: `The pull request is ${positionText}. Only the pull request at the bottom of the `
          + `stack, that is the lowest one which hasn't been merged or closed yet${bottomLink}, runs `
          + `the CI in apache/pulsar.`,
        remedy: stackRemedy
      });
    }
  } else if (!matchesAnyPattern(pullRequest.base.ref, trunkBranches)) {
    // Not resolved as a GitHub stack: a pull request that targets a branch which isn't a trunk branch
    // is a dependent pull request stacked on top of another one.
    core.info(`#${number} targets the '${pullRequest.base.ref}' branch which isn't a trunk branch.`);
    blockers.push({
      reason: `The pull request targets the \`${pullRequest.base.ref}\` branch instead of a trunk `
        + `branch (${trunkBranches.map(pattern => `\`${pattern}\``).join(', ')}), so it is stacked on `
        + `top of another pull request. Only the pull request at the bottom of a stack runs the CI in `
        + `apache/pulsar.`,
      remedy: stackRemedy
    });
  }

  if (blockers.length === 0) {
    core.info(`#${number} is ready for running the CI.`);
    return;
  }

  await core.summary
    .addRaw(renderSummary({ pullRequestUrl: eventPullRequest.html_url, blockers, config }))
    .write();
  core.setFailed(`#${number} isn't ready for running the CI in ${owner}/${repo}. `
    + `See the job summary for instructions on how to proceed.`);
};
