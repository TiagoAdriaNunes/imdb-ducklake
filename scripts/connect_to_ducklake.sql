install ducklake;
load ducklake;
attach 'ducklake:postgres:dbname=''ducklake_catalog'' host=''localhost'' port=5432 user=''imdb'' password=''imdb-local-dev''' as imdb_lake -- noqa: LT05
(
    DATA_PATH 'D:/github/imdb-ducklake/data/ducklake/storage',
    METADATA_SCHEMA 'imdb_lake',
    OVERRIDE_DATA_PATH true,
    READ_ONLY
);
use imdb_lake;
