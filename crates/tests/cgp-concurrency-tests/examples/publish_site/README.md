# Preview a site for publication

A site has sections. Each section contains articles, and each article can
have several revisions. This example picks the newest approved revision
of each article and prints the pages and problems in a section report.
The ordered preview submits all sections as one site request with
`stream::once`. An open stream of site requests can receive each site's
ordered reports before the source closes. Everything runs in memory. “Published” counts pages that rendered successfully.

Run from the workspace root. The example needs no network connection or runtime features.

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

The difference between `start` and `faq` matters. A draft lets the search
continue. Once a revision is approved, a later failure never silently
publishes an older version.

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

The [preview](live.rs) uses `Map<PublishArticle, UseField<Symbol!("article_limit")>>`
with the same `Publish` tag and three article slots as the section report.
It reads one outcome at a time. Rust's `Result::transpose` and `filter_map`
pass pages and issues to the display and skip `Ok(None)`. Entries appear
as they become ready. The [open-feed test](tests.rs) supplies a later
article while Start is waiting and closes the feed before releasing Start.

## How the handlers fit together

Start in [main.rs](main.rs). `PublishSection` handles a group of articles.
`PublishArticle` handles one history. The [revision rules](revision.rs) decide
what counts as approved, check the title and render the chosen revision.

```text
Map over sections
  FilterMap over articles in this section
    Find the first approved revision
    If found, ComposeHandlers runs two steps in order
      Validate the title
      BranchHandlers chooses one renderer
        Markdown   Add a heading and the body
        PlainText  Put the title and body on separate lines
  Fold the pages and issues into one report, in input order
```

Only the chosen renderer loads the body. A load failure keeps the revision ID in the report.

`FilterMap` keeps pages (`Ok(Some(page))`) and problems (`Err(issue)`).
It leaves out articles with no approved revision (`Ok(None)`). `Fold`
starts with the section name and zero pages, so even an all-draft section
gets a report.

The `Publish` tag tells CGP which handlers belong to this operation.
`PromoteRef` lets a check borrow a revision so the selected renderer can
take ownership without cloning it.

## Why two limits?

`Map` can work on two sections at once. Each section has its own `FilterMap`
limit of three articles. With enough input, six articles can be in progress.
If News has only one article, Guides still gets at most three.

`InlineExecution` runs the work in the calling task. When one body load
waits, another can make progress. No worker threads are required. The
limits cap active calls. Completed pages and reports can still accumulate
for the whole batch.

The ordered report's sample bodies are ready immediately. The [tests](tests.rs) pause six
loads to exercise both limits. The first load fails last, yet its issue
appears first and later pages remain in order.
