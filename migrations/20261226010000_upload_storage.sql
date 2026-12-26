-- PUT reservations cannot resume after restart. Multipart uploads keep their
-- original destination even when the bucket's route changes.
ALTER TABLE multipart_uploads ADD COLUMN target_storage_id BIGINT
    REFERENCES telegram_storage_binding(id);

-- Earlier releases named dedicated stores after their buckets. Prefer
-- actual placements over that convention. If an old upload spans stores,
-- leave it unassigned so it can be completed or aborted, never misrouted.
WITH placements AS (
    SELECT p.upload_id, b.storage_id
      FROM multipart_parts p
      JOIN multipart_part_blocks pb ON pb.part_id = p.id
      JOIN telegram_blocks b ON b.id = pb.block_id
    UNION ALL
    SELECT upload_id, storage_id FROM telegram_upload_attempts
    UNION ALL
    SELECT staging_upload_id, storage_id FROM telegram_blocks WHERE staging_upload_id IS NOT NULL
), targets AS (
    SELECT u.upload_id,
           CASE WHEN min(p.storage_id) = max(p.storage_id) THEN min(p.storage_id)
                WHEN count(p.storage_id) = 0 THEN coalesce(d.id, g.id) END AS storage_id
      FROM multipart_uploads u
      LEFT JOIN placements p ON p.upload_id = u.upload_id
      LEFT JOIN telegram_storage_binding d ON d.name = u.bucket
      LEFT JOIN telegram_storage_binding g ON g.id = 0
     WHERE u.kind = 'multipart'
     GROUP BY u.upload_id, d.id, g.id
)
UPDATE multipart_uploads SET target_storage_id = t.storage_id
  FROM targets t JOIN telegram_storage_binding s ON s.id = t.storage_id
 WHERE multipart_uploads.upload_id = t.upload_id;

CREATE INDEX idx_upload_target ON multipart_uploads(target_storage_id, expires_at)
    WHERE target_storage_id IS NOT NULL;
