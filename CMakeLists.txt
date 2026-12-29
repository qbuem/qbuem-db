cmake_minimum_required(VERSION 3.20)
project(qbuem-db
    VERSION 3.1.0
    LANGUAGES CXX
    DESCRIPTION "Database drivers for qbuem-stack that do not block its reactors"
    HOMEPAGE_URL "https://github.com/qbuem/qbuem-db")

get_property(_multi_config GLOBAL PROPERTY GENERATOR_IS_MULTI_CONFIG)
if(CMAKE_SOURCE_DIR STREQUAL PROJECT_SOURCE_DIR)
    set(QBUEM_DB_TOP_LEVEL ON)
    if(NOT _multi_config AND NOT CMAKE_BUILD_TYPE)
        message(STATUS "[qbuem-db] No CMAKE_BUILD_TYPE given: Release")
        set(CMAKE_BUILD_TYPE Release CACHE STRING "Type of the build" FORCE)
    endif()
else()
    set(QBUEM_DB_TOP_LEVEL OFF)
endif()

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
if(NOT DEFINED CMAKE_POSITION_INDEPENDENT_CODE)
    set(CMAKE_POSITION_INDEPENDENT_CODE ON)
endif()

include(CMakePackageConfigHelpers)
include(FetchContent)
include(GNUInstallDirs)

# ── Options ──────────────────────────────────────────────────────────────────
# Only the one for SQLite needs a library, the others speak the protocols themselves. TLS needs OpenSSL.
option(QBUEM_DB_POSTGRESQL  "PostgreSQL" ON)
option(QBUEM_DB_MYSQL       "MySQL and MariaDB" ON)
option(QBUEM_DB_REDIS       "Redis" ON)
option(QBUEM_DB_SQLITE      "SQLite, needs its library 3.37 or later" ON)
find_package(OpenSSL 3.0 QUIET)
option(QBUEM_DB_TLS         "TLS for all of them, needs OpenSSL 3.0 or later" ${OPENSSL_FOUND})
option(QBUEM_DB_BUILD_TESTS "Build the tests"          ${QBUEM_DB_TOP_LEVEL})
option(QBUEM_DB_BUILD_BENCH "Build the benchmarks"     ${QBUEM_DB_TOP_LEVEL})
option(QBUEM_DB_INSTALL     "Generate install rules"   ${QBUEM_DB_TOP_LEVEL})
option(QBUEM_DB_WERROR      "Treat warnings as errors" OFF)
set(QBUEM_DB_SANITIZE "" CACHE STRING "Sanitizers for everything: asan (with UBSan) | tsan")
set(QBUEM_DB_STACK_TAG "v4.2.0" CACHE STRING "qbuem-stack, if it is neither part of the project nor installed")

if(QBUEM_DB_SANITIZE STREQUAL "asan")
    add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer -g -O1)
    add_link_options(-fsanitize=address,undefined)
elseif(QBUEM_DB_SANITIZE STREQUAL "tsan")
    add_compile_options(-fsanitize=thread -fno-omit-frame-pointer -g -O1)
    add_link_options(-fsanitize=thread)
elseif(NOT QBUEM_DB_SANITIZE STREQUAL "")
    message(FATAL_ERROR "QBUEM_DB_SANITIZE is asan or tsan")
endif()

# ── qbuem-stack ──────────────────────────────────────────────────────────────
# Part of the project already, installed, or fetched. -DFETCHCONTENT_SOURCE_DIR_QBUEM_STACK=<dir>
# takes one from the disk.
if(NOT TARGET qbuem-stack::net AND NOT FETCHCONTENT_SOURCE_DIR_QBUEM_STACK)
    find_package(qbuem-stack 4.2 QUIET)
endif()
if(NOT TARGET qbuem-stack::net)
    FetchContent_Declare(qbuem_stack
        GIT_REPOSITORY https://github.com/qbuem/qbuem-stack.git
        GIT_TAG        ${QBUEM_DB_STACK_TAG})
    set(QBUEM_INSTALL ${QBUEM_DB_INSTALL} CACHE BOOL "" FORCE) # what is installed here refers to it
    FetchContent_MakeAvailable(qbuem_stack)
endif()

# ── Libraries ────────────────────────────────────────────────────────────────
set(QBUEM_DB_MODULES "")

# qbuem_db_module(<name> [SOURCES <file>...] [DEPS <library>...] [PRIVATE_DEPS <library>...])
function(qbuem_db_module name)
    cmake_parse_arguments(ARG "" "" "SOURCES;DEPS;PRIVATE_DEPS" ${ARGN})
    set(target qbuem_db_${name})
    if(ARG_SOURCES)
        set(scope PUBLIC)
        add_library(${target} ${ARG_SOURCES})
        target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic $<$<BOOL:${QBUEM_DB_WERROR}>:-Werror>)
        set_target_properties(${target} PROPERTIES VERSION ${PROJECT_VERSION} SOVERSION ${PROJECT_VERSION_MAJOR}
            INSTALL_RPATH "$<IF:$<PLATFORM_ID:Darwin>,@loader_path,$ORIGIN>") # the libraries it needs are beside it
        target_link_libraries(${target} PRIVATE ${ARG_PRIVATE_DEPS})
    else()
        set(scope INTERFACE)
        add_library(${target} INTERFACE)
    endif()
    add_library(qbuem-db::${name} ALIAS ${target})
    set_target_properties(${target} PROPERTIES EXPORT_NAME ${name})
    target_include_directories(${target} ${scope}
        $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include> $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
    target_compile_features(${target} ${scope} cxx_std_23)
    target_link_libraries(${target} ${scope} qbuem-stack::net ${ARG_DEPS})
    set(QBUEM_DB_MODULES ${QBUEM_DB_MODULES} ${target} PARENT_SCOPE)
endfunction()

if(QBUEM_DB_TLS)
    find_package(OpenSSL 3.0 REQUIRED)
    qbuem_db_module(tls DEPS OpenSSL::SSL OpenSSL::Crypto)
    target_include_directories(qbuem_db_tls INTERFACE $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/tls/include>)
endif()
message(STATUS "[qbuem-db] TLS: ${QBUEM_DB_TLS}")
function(qbuem_db_use_tls name)
    if(QBUEM_DB_TLS)
        target_link_libraries(qbuem_db_${name} PRIVATE qbuem-db::tls)
        target_compile_definitions(qbuem_db_${name} PRIVATE QBUEM_DB_HAS_TLS)
    endif()
endfunction()

qbuem_db_module(orm)
qbuem_db_module(migration)

if(QBUEM_DB_POSTGRESQL)
    qbuem_db_module(postgresql_driver SOURCES src/postgresql_driver.cpp)
    qbuem_db_use_tls(postgresql_driver)
endif()

if(QBUEM_DB_MYSQL)
    qbuem_db_module(mysql_driver SOURCES src/mysql_driver.cpp)
    qbuem_db_use_tls(mysql_driver)
endif()

if(QBUEM_DB_SQLITE)
    find_package(SQLite3 3.37 REQUIRED)
    if(NOT TARGET SQLite3::SQLite3) # its name since CMake 4.3
        add_library(SQLite3::SQLite3 INTERFACE IMPORTED GLOBAL)
        target_link_libraries(SQLite3::SQLite3 INTERFACE SQLite::SQLite3)
    endif()
    qbuem_db_module(sqlite3_driver SOURCES src/sqlite3_driver.cpp PRIVATE_DEPS SQLite3::SQLite3)
endif()

if(QBUEM_DB_REDIS)
    qbuem_db_module(redis_client SOURCES src/redis_client.cpp DEPS qbuem-stack::channel qbuem-stack::transport)
    qbuem_db_use_tls(redis_client)
endif()

# ── Installation ─────────────────────────────────────────────────────────────
if(QBUEM_DB_INSTALL)
    set(_package ${CMAKE_INSTALL_LIBDIR}/cmake/qbuem-db)
    set(_package_needs_sqlite OFF)
    if(QBUEM_DB_SQLITE AND NOT BUILD_SHARED_LIBS)
        set(_package_needs_sqlite ON)
    endif()
    install(TARGETS ${QBUEM_DB_MODULES} EXPORT qbuem-db-targets
        ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
        LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
        RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
    install(DIRECTORY include/qbuem DESTINATION ${CMAKE_INSTALL_INCLUDEDIR} FILES_MATCHING PATTERN "*.hpp")
    if(QBUEM_DB_TLS)
        install(DIRECTORY tls/include/qbuem DESTINATION ${CMAKE_INSTALL_INCLUDEDIR} FILES_MATCHING PATTERN "*.hpp")
    endif()
    install(FILES LICENSE DESTINATION ${CMAKE_INSTALL_DATADIR}/licenses/qbuem-db)
    install(EXPORT qbuem-db-targets NAMESPACE qbuem-db:: DESTINATION ${_package})
    configure_package_config_file(cmake/qbuem-db-config.cmake.in
        ${CMAKE_CURRENT_BINARY_DIR}/qbuem-db-config.cmake INSTALL_DESTINATION ${_package})
    write_basic_package_version_file(${CMAKE_CURRENT_BINARY_DIR}/qbuem-db-config-version.cmake
        VERSION ${PROJECT_VERSION} COMPATIBILITY SameMajorVersion)
    install(FILES
        ${CMAKE_CURRENT_BINARY_DIR}/qbuem-db-config.cmake
        ${CMAKE_CURRENT_BINARY_DIR}/qbuem-db-config-version.cmake
        DESTINATION ${_package})
endif()

# ── Tests and benchmarks ─────────────────────────────────────────────────────
if(QBUEM_DB_BUILD_TESTS)
    enable_testing()
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    FetchContent_Declare(googletest
        GIT_REPOSITORY https://github.com/google/googletest.git
        GIT_TAG        v1.14.0)
    FetchContent_MakeAvailable(googletest)
    add_subdirectory(tests)
endif()
if(QBUEM_DB_BUILD_BENCH)
    add_subdirectory(bench)
endif()
