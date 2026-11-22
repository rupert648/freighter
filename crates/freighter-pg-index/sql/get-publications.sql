select cv.version,
       cv.created_at,
       cv.published_by_id,
       cv.published_by_login,
       cv.crate_size,
       cv.description,
       cv.documentation,
       cv.homepage,
       cv.license,
       cv.repository
from crates c
         join crate_versions cv on cv.crate = c.id
where c.name = $1
  and c.registry = ''
  and cv.created_at is not null
