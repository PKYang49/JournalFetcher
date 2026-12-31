-- Original PDFs for the reading page. The file itself lives in the private R2
-- bucket (binding FILES); this table tracks whether it has been fetched yet.
-- `abstract` is what the page shows when the PDF cannot be obtained.
CREATE TABLE article_files (
    identifier TEXT PRIMARY KEY,
    ts TEXT NOT NULL,
    week TEXT NOT NULL,
    pmid TEXT NOT NULL DEFAULT '',
    doi TEXT NOT NULL DEFAULT '',
    journal TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL CHECK (
        status IN ('pending', 'processing', 'ready', 'unavailable')
    ),
    note TEXT NOT NULL DEFAULT '',
    abstract TEXT NOT NULL DEFAULT ''
);

CREATE INDEX article_files_status_idx ON article_files (status);
