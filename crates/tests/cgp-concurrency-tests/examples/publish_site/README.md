# Preview a site for publication

Select the newest approved revision of each article and report pages
and issues by section. “Published” means rendered in memory.

`stream::once` submits the whole site as one request. An open feed can
return each site’s ordered report before closure. Run from the workspace
root without network access or runtime features.

```sh
cargo run --locked -p cgp-concurrency-tests --no-default-features --example publish_site
```

## Follow the sample

`start@2` means revision 2 of the article `start`. The caller supplies
revisions newest first. The example reads them in that order without sorting.

| Article | What happens | Report |
| --- | --- | --- |
| `start` | Revision 2 is a draft, so the search continues to approved revision 1. | Render `start@1` as Markdown. |
| `tips` | The only revision is a draft. | Skip the article. |
| `faq` | Revision 2 is approved but has a blank title. Selection has already ended, so revision 1 stays unread. | Record the problem with `faq@2`. |
| `help` | Revision 1 is approved and has a title. The earlier FAQ error does not stop this article. | Render `help@1` as plain text. |
| `news` | The approval status of revision 2 is unavailable. The search stops before revision 1. | Record the problem with `news@2`. |

A draft continues the search. Approval ends it, even if rendering later
fails. The preview never falls back to an older approved revision.

## Expected output

```text
Guides (2 published)
start@1
# Start

Install the tools.
faq@2 — missing title
help@1
Help
Contact support.
News (0 published)
news@2 — review unavailable
```

## Live article preview

```sh
cargo run --locked -p cgp-concurrency-tests --no-default-features --example publish_site -- --live
```

The live preview holds the body of `start@1` while it displays the FAQ
issue and the Help page. It then releases Start and displays the rendered
Markdown. The draft-only Tips article produces no display entry.

The [preview](live.rs) calls `ArticlesStage::stream` on the report’s
`stream::FilterMap<PublishArticle, ArticleLimit>` binding. It releases skips
and delivers pages and issues as they become ready. The [open-feed test](tests.rs) supplies a later
article while Start is waiting and closes the feed before releasing Start.

## How the handlers fit together

Start in [main.rs](main.rs). `PublishSection` handles a group of articles.
`PublishArticle` handles one history. The [revision rules](revision.rs) decide
what counts as approved, check the title and render the chosen revision.

```text
CollectMap over the section stream
  FilterMap over the article histories in this section
    Find the first approved revision
    If found, ComposeHandlers runs two steps in order
      Validate the title
      BranchHandlers chooses one renderer
        Markdown   Add a heading and the body
        PlainText  Put the title and body on separate lines
  Fold the pages and issues into one report, in input order
```

Only the chosen renderer loads the body. A load failure keeps the revision ID in the report.

`ArticlesStage::compute_async` returns pages and issues in article order.
It skips `Ok(None)` for draft-only articles. `Fold`
starts with the section name and zero pages, so even an all-draft section
gets a report.

The `Publish` tag tells CGP which handlers belong to this operation.
`PromoteRef` lets a check borrow a revision so the selected renderer can
take ownership without cloning it.

## Why two limits?

`CollectMap` can work on two sections at once. Each section has its own article
limit of three articles. With enough input, six articles can be in progress.
If News has only one article, Guides still gets at most three.

`InlineExecution` runs the work in the calling task. When one body load
waits, another can make progress. No worker threads are required. The
limits cap active calls. Completed pages and reports can still accumulate
for the whole batch.

The ordered report's sample bodies are ready immediately. The [tests](tests.rs) pause six
loads to exercise both limits. The first load fails last, yet its issue
appears first and later pages remain in order.
