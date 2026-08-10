# Management UI preview

The preview starts the manager with a temporary SQLite catalog containing three
sample revisions. It is intended for checking the list, filters, sorting,
revision details, and retention form without first publishing a Lance dataset.

![Management UI showing sample revisions](images/management-ui.png)

## Start the preview

Prerequisite: Rust 1.85 or newer.

From the repository root, run:

```sh
bash scripts/preview-ui.sh
```

The script:

1. Creates a temporary SQLite catalog.
2. Populates three revisions with different branches, retention policies,
   storage sizes, costs, creators, and pipelines.
3. Starts the manager with its UI on `127.0.0.1:8080`.
4. Opens [http://127.0.0.1:8080/revisions](http://127.0.0.1:8080/revisions) on
   macOS.

Open the URL manually if the browser does not launch automatically.

## Explore the UI

- Expand **Filters and sorting** to filter by creator, creation time, or
  deletion timestamp and change the ordering.
- Select **Manage retention** (or the revision URI) to open its detail page.
- Change the retention duration or select **Retain forever** on an active
  revision.

Press `Ctrl-C` in the terminal to stop the manager. The script then removes the
temporary database.

## Important limitation

The sample rows are catalog-only demonstration data. Their file URIs do not
point to real Lance datasets. Do not run the reconciler against the preview
database because branch deletion cannot succeed for those sample locations.
