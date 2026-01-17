#include <chrono>
#include <csignal>
#include <cstdio>
#include <errno.h>
#include <fstream>
#include <getopt.h>
#include <grpcpp/grpcpp.h>
#include <grpcpp/impl/codegen/status_code_enum.h>
#include <iomanip>
#include <iostream>
#include <limits.h>
#include <regex>
#include <sstream>
#include <string>
#include <sys/inotify.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "dfslib-clientnode-p1.h"
#include "dfslib-shared-p1.h"
#include "proto-src/dfs-service.grpc.pb.h"
#include "proto-src/dfs-service.pb.h"
#include "src/dfslibx-clientnode-p1.h"

using grpc::Channel;
using grpc::ClientContext;
using grpc::ClientReader;
using grpc::ClientWriter;
using grpc::Status;
using grpc::StatusCode;

//
// STUDENT INSTRUCTION:
//
// You may want to add aliases to your namespaced service methods here.
// All of the methods will be under the `dfs_service` namespace.
//
// For example, if you have a method named MyMethod, add
// the following:
//
//      using dfs_service::MyMethod
//

DFSClientNodeP1::DFSClientNodeP1() : DFSClientNode() {}

DFSClientNodeP1::~DFSClientNodeP1() noexcept {}

StatusCode DFSClientNodeP1::Store(const std::string &filename) {
  ClientContext context;
  dfs_service::StoreFileRequest request;
  dfs_service::StoreFileResponse response;

  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::milliseconds(this->deadline_timeout));

  std::ifstream inFile(MountPath() + filename, std::ios::binary);

  if (!inFile.is_open()) {
    std::cerr << "File not found: " << filename << std::endl;
    return StatusCode::NOT_FOUND;
  }

  auto writer = this->service_stub->StoreFile(&context, &response);

  request.set_request(filename);

  char buffer[1024];

  while (inFile.read(buffer, sizeof(buffer))) {
    request.set_content(std::string(buffer, inFile.gcount()));
    writer->Write(request);
  }

  if (inFile.gcount() > 0) {
    request.set_content(std::string(buffer, inFile.gcount()));
    writer->Write(request);
  }

  writer->WritesDone();
  Status status = writer->Finish();

  if (status.ok()) {
    std::cout << "Server response: " << response.response() << std::endl;
    return StatusCode::OK;
  } else {
    if (status.error_code() == StatusCode::DEADLINE_EXCEEDED) {
      return StatusCode::DEADLINE_EXCEEDED;
    } else if (status.error_code() == StatusCode::NOT_FOUND) {
      return StatusCode::NOT_FOUND;
    }
    return StatusCode::CANCELLED;
  }
}

StatusCode DFSClientNodeP1::Fetch(const std::string &filename) {

  //
  // STUDENT INSTRUCTION:
  //
  // Add your request to fetch a file here. This method should
  // connect to your gRPC service implementation method
  // that can accept a file request and return the contents
  // of a file from the service.
  //
  // As with the store function, you'll need to stream the
  // contents, so consider the use of gRPC's ClientReader.
  //
  // The StatusCode response should be:
  //
  // StatusCode::OK - if all went well
  // StatusCode::DEADLINE_EXCEEDED - if the deadline timeout occurs
  // StatusCode::NOT_FOUND - if the file cannot be found on the server
  // StatusCode::CANCELLED otherwise
  //
  //

  ClientContext context;
  dfs_service::FetchFileRequest request;
  dfs_service::FetchFileResponse response;

  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::milliseconds(this->deadline_timeout));

  std::ofstream outFile(MountPath() + filename, std::ios::binary);

  if (!outFile.is_open()) {
    std::cerr << "File not found: " << filename << std::endl;
    return StatusCode::NOT_FOUND;
  }

  request.set_request(filename);
  auto reader = this->service_stub->FetchFile(&context, request);

  while (reader->Read(&response)) {
    outFile.write(response.content().data(), response.content().size());
  }

  outFile.close();
  Status status = reader->Finish();

  if (status.ok()) {
    std::cout << "Server response: " << response.response() << std::endl;
    return StatusCode::OK;
  } else {
    if (status.error_code() == StatusCode::DEADLINE_EXCEEDED) {
      return StatusCode::DEADLINE_EXCEEDED;
    } else if (status.error_code() == StatusCode::NOT_FOUND) {
      return StatusCode::NOT_FOUND;
    }
    return StatusCode::CANCELLED;
  }
  return StatusCode::OK;
}

StatusCode DFSClientNodeP1::Delete(const std::string &filename) {

  //
  // STUDENT INSTRUCTION:
  //
  // Add your request to delete a file here. Refer to the Part 1
  // student instruction for details on the basics.
  //
  // The StatusCode response should be:
  //
  // StatusCode::OK - if all went well
  // StatusCode::DEADLINE_EXCEEDED - if the deadline timeout occurs
  // StatusCode::NOT_FOUND - if the file cannot be found on the server
  // StatusCode::CANCELLED otherwise
  ClientContext context;
  dfs_service::DeleteFileRequest request;
  dfs_service::DeleteFileResponse response;

  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::milliseconds(this->deadline_timeout));

  request.set_request(filename);

  auto status = this->service_stub->DeleteFile(&context, request, &response);

  if (status.ok()) {
    std::cout << "File deleted successfully: " << response.response()
              << std::endl;
    return StatusCode::OK;
  } else {
    std::cerr << "Error deleting file: " << status.error_message() << std::endl;
    return StatusCode::CANCELLED;
  }
}

StatusCode DFSClientNodeP1::List(std::map<std::string, int> *file_map,
                                 bool display) {

  //
  // STUDENT INSTRUCTION:
  //
  // Add your request to list all files here. This method
  // should connect to your service's list method and return
  // a list of files using the message type you created.
  //
  // The file_map parameter is a simple map of files. You should fill
  // the file_map with the list of files you receive with keys as the
  // file name and values as the modified time (mtime) of the file
  // received from the server.
  //
  // The StatusCode response should be:
  //
  // StatusCode::OK - if all went well
  // StatusCode::DEADLINE_EXCEEDED - if the deadline timeout occurs
  // StatusCode::CANCELLED otherwise
  //
  //
  dfs_service::ListFilesRequest request;
  dfs_service::ListFilesResponse response;
  ClientContext context;

  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::milliseconds(this->deadline_timeout));

  Status status = this->service_stub->ListFiles(&context, request, &response);

  if (status.ok()) {
    std::cout << "Files in directory:\n";
    for (const auto &file : response.files()) {
      if (file.name().empty()) {
        continue;
      }

      std::cout << "Name: " << file.name()
                << ", Modified at: " << file.modified_at() << "\n";
      file_map->insert({file.name(), file.modified_at()});
    }
  } else {
    std::cerr << "Error: " << status.error_message() << std::endl;
    return StatusCode::CANCELLED;
  }
  return StatusCode::OK;
}

StatusCode DFSClientNodeP1::Stat(const std::string &filename,
                                 void *file_status) {

  //
  // STUDENT INSTRUCTION:
  //
  // Add your request to get the status of a file here. This method should
  // retrieve the status of a file on the server. Note that you won't be
  // tested on this method, but you will most likely find that you need
  // a way to get the status of a file in order to synchronize later.
  //
  // The status might include data such as name, size, mtime, crc, etc.
  //
  // The file_status is left as a void* so that you can use it to pass
  // a message type that you defined. For instance, may want to use that message
  // type after calling Stat from another method.
  //
  // The StatusCode response should be:
  //
  // StatusCode::OK - if all went well
  // StatusCode::DEADLINE_EXCEEDED - if the deadline timeout occurs
  // StatusCode::NOT_FOUND - if the file cannot be found on the server
  // StatusCode::CANCELLED otherwise
  //
  //
  dfs_service::FileStatusRequest request;
  dfs_service::FileStatusResponse response;
  ClientContext context;

  request.set_request(filename);

  Status status = this->service_stub->GetStatus(&context, request, &response);

  if (!status.ok()) {
    return StatusCode::CANCELLED;
  }

  std::cout << "Name: " << response.response()
            << ", Modified at: " << response.modified_at()
            << ", File size: " << response.file_size() << "\n";

  return StatusCode::OK;
}

//
// STUDENT INSTRUCTION:
//
// Add your additional code here, including
// implementations of your client methods
//
