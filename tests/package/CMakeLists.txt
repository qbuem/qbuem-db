# Uses an installed qbuem-db as another project would: one program for each component. See tool/test_package.sh.
cmake_minimum_required(VERSION 3.20)
project(qbuem_db_package_test LANGUAGES CXX)
enable_testing()

function(use component header code)
    file(WRITE ${CMAKE_CURRENT_BINARY_DIR}/${component}.cpp
        "#include <qbuem/db/${header}>\nusing namespace qbuem;\nint main() { ${code} }\n")
    find_package(qbuem-db REQUIRED COMPONENTS ${component})
    add_executable(use_${component} ${CMAKE_CURRENT_BINARY_DIR}/${component}.cpp)
    target_link_libraries(use_${component} PRIVATE qbuem-db::${component})
    add_test(NAME ${component} COMMAND use_${component})
endfunction()

use(orm               orm.hpp                "return db::orm::from_value<int>(\"0\");")
use(migration         migration/migrator.hpp "return db::migration::split_sql(\"a;b\", false).size() == 2 ? 0 : 1;")
use(postgresql_driver postgresql_driver.hpp  "return db::make_postgresql_driver() ? 0 : 1;")
use(mysql_driver      mysql_driver.hpp       "return db::make_mysql_driver() ? 0 : 1;")
use(sqlite3_driver    sqlite3_driver.hpp     "return db::make_sqlite_driver() ? 0 : 1;")
use(redis_client      redis_client.hpp       "return redis::RedisConfig::from(\"redis://localhost\") ? 0 : 1;")
