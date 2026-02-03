cmake_minimum_required(VERSION 3.20)
project(orderbook_cpp LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_executable(orderbook_cpp main.cpp)

find_package(Boost CONFIG REQUIRED COMPONENTS system)
find_package(OpenSSL REQUIRED)
find_package(ZLIB REQUIRED)
find_package(nlohmann_json CONFIG REQUIRED)

target_link_libraries(orderbook_cpp PRIVATE
  Boost::system
  OpenSSL::SSL
  OpenSSL::Crypto
  ZLIB::ZLIB
  nlohmann_json::nlohmann_json
)

if (WIN32)
  target_link_libraries(orderbook_cpp PRIVATE ws2_32 crypt32 mswsock)
endif()
