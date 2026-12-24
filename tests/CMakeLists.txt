# The servers are found through QBUEM_TEST_PG and the like; tool/servers.sh starts them.
function(qbuem_db_test name)
    add_executable(qbuem_db_${name}_test ${name}_test.cpp)
    target_link_libraries(qbuem_db_${name}_test PRIVATE ${ARGN} GTest::gtest_main)
    target_compile_options(qbuem_db_${name}_test PRIVATE -Wall -Wextra $<$<BOOL:${QBUEM_DB_WERROR}>:-Werror>)
    add_test(NAME ${name} COMMAND qbuem_db_${name}_test)
endfunction()

if(TARGET qbuem-db::postgresql_driver)
    qbuem_db_test(postgresql qbuem-db::postgresql_driver)
endif()
if(TARGET qbuem-db::redis_client AND TARGET qbuem-stack::tls)
    qbuem_db_test(redis qbuem-db::redis_client qbuem-stack::tls)
endif()
