if(TARGET qbuem-db::postgresql_driver)
    add_executable(bench_postgresql bench_postgresql.cpp)
    target_link_libraries(bench_postgresql PRIVATE qbuem-db::postgresql_driver PostgreSQL::PostgreSQL)
endif()
