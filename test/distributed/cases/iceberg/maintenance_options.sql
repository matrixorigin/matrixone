-- These options must be rejected before resolving the target catalog.
call iceberg_rewrite_manifests('dist_iceberg_opts.sales.orders', 'retain_last=3');
call iceberg_expire_snapshots('dist_iceberg_opts.sales.orders', 'Retain_Lsat=3');
call iceberg_rewrite_data_files('dist_iceberg_opts.sales.orders', 'ref=Audit,Ref=main');
