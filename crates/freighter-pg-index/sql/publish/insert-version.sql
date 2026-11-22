insert into crate_versions (crate, version, cksum, yanked, links, created_at, published_by_id,
                            published_by_login, crate_size, description, documentation, homepage,
                            license, repository)
values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
returning id
