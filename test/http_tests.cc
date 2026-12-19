/***************************************************************
 *
 * Copyright (C) 2024, Pelican Project, Morgridge Institute for Research
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you
 * may not use this file except in compliance with the License.  You may
 * obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 ***************************************************************/

#include "../src/HTTPCommands.hh"
#include "../src/HTTPFileSystem.hh"

#include <XrdOuc/XrdOucEnv.hh>
#include <XrdSys/XrdSysError.hh>
#include <XrdSys/XrdSysLogger.hh>
#include <execinfo.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <csignal>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <map>
#include <memory>
#include <string>
#include <sys/stat.h>
#include <vector>

std::string g_ca_file;
std::string g_config_file;
std::string g_config_file_webdav;
std::string g_config_file_auto;
std::string g_config_file_multi;
std::string g_url;

void parseEnvFile() {
	const char *fname = getenv("ENV_FILE");
	if (!fname) {
		std::cerr << "No env file specified" << std::endl;
		exit(1);
	}
	std::cout << "Using env file: " << fname << std::endl;

	std::ifstream fh(fname);
	if (!fh.is_open()) {
		std::cerr << "Failed to open env file: " << strerror(errno);
		exit(1);
	}
	std::string line;
	while (std::getline(fh, line)) {
		auto idx = line.find("=");
		if (idx == std::string::npos) {
			continue;
		}
		auto key = line.substr(0, idx);
		auto val = line.substr(idx + 1);
		if (key == "X509_CA_FILE") {
			g_ca_file = val;
			setenv("X509_CERT_FILE", g_ca_file.c_str(), 1);
		} else if (key == "XROOTD_URL") {
			g_url = val;
		} else if (key == "XROOTD_CFG") {
			g_config_file = val;
		} else if (key == "XROOTD_CFG_WEBDAV") {
			g_config_file_webdav = val;
		} else if (key == "XROOTD_CFG_AUTO") {
			g_config_file_auto = val;
		} else if (key == "XROOTD_CFG_MULTI") {
			g_config_file_multi = val;
		}
	}
}

TEST(TestHTTPFile, TestList) {
	XrdSysLogger log;

	XrdOucEnv env;
	HTTPFileSystem fs(&log, g_config_file.c_str(), &env);

	struct stat si;
	auto rc = fs.Stat("/testdir/", &si, 0, &env);
	ASSERT_EQ(rc, 0);
	ASSERT_EQ(si.st_size, 4096);

	auto fd_raw = fs.newDir();
	ASSERT_NE(fd_raw, nullptr);
	std::unique_ptr<XrdOssDF> fd(fd_raw);
	struct stat statStruct;
	fd->StatRet(&statStruct);

	rc = fd->Open("/testdir", O_RDONLY, 0700, env);
	ASSERT_EQ(rc, -EISDIR);
	ASSERT_EQ(fd->Opendir("/testdir", env), 0);

	char buf[255];
	auto res = fd->Readdir(buf, 255);
	ASSERT_EQ(res, 15);
}

// Read an entire directory into a name -> stat map using the OSS interface.
static std::map<std::string, struct stat>
listDirectory(HTTPFileSystem &fs, const char *path, XrdOucEnv &env) {
	std::map<std::string, struct stat> entries;
	std::unique_ptr<XrdOssDF> fd(fs.newDir());
	struct stat entryStat;
	fd->StatRet(&entryStat);
	if (fd->Opendir(path, env) != 0) {
		return entries;
	}
	char buf[512];
	while (true) {
		auto n = fd->Readdir(buf, sizeof(buf));
		if (n <= 0 || buf[0] == '\0') {
			break;
		}
		// Readdir populates the stat struct registered via StatRet for the
		// entry it just returned.
		entries[std::string(buf)] = entryStat;
	}
	return entries;
}

// The listing flavor of the export serving `path`.
static RemoteFlavor flavorOf(HTTPFileSystem &fs, const char *path) {
	std::string object;
	auto exp = fs.ResolvePath(path, object);
	return exp ? exp->getResolvedFlavor() : RemoteFlavor::Unknown;
}

// List a mixed directory (one file, one subdirectory) over the WebDAV
// (PROPFIND) flavor and verify the entries, their types, and sizes.
TEST(TestHTTPFile, TestListWebDAV) {
	ASSERT_FALSE(g_config_file_webdav.empty())
		<< "webdav config file not provided by the test harness";

	XrdSysLogger log;
	XrdOucEnv env;
	HTTPFileSystem fs(&log, g_config_file_webdav.c_str(), &env);
	ASSERT_EQ(flavorOf(fs, "/listdir"), RemoteFlavor::Webdav);

	auto entries = listDirectory(fs, "/listdir", env);
	ASSERT_EQ(entries.size(), 2u);
	ASSERT_EQ(entries.count("file_a.txt"), 1u);
	ASSERT_EQ(entries.count("subdir"), 1u);

	EXPECT_TRUE(S_ISREG(entries["file_a.txt"].st_mode));
	EXPECT_EQ(entries["file_a.txt"].st_size, 10);
	EXPECT_TRUE(S_ISDIR(entries["subdir"].st_mode));
}

// A WebDAV listing of a directory containing a single file returns exactly
// that file (and not the collection's own self-entry).
TEST(TestHTTPFile, TestListWebDAVSingleFile) {
	ASSERT_FALSE(g_config_file_webdav.empty());

	XrdSysLogger log;
	XrdOucEnv env;
	HTTPFileSystem fs(&log, g_config_file_webdav.c_str(), &env);

	auto entries = listDirectory(fs, "/testdir", env);
	ASSERT_EQ(entries.size(), 1u);
	ASSERT_EQ(entries.count("hello_world.txt"), 1u);
	EXPECT_TRUE(S_ISREG(entries["hello_world.txt"].st_mode));
	EXPECT_EQ(entries["hello_world.txt"].st_size, 13);
}

// The "auto" flavor probes the remote with OPTIONS; XRootD advertises WebDAV,
// so the flavor must resolve to WebDAV and produce the same listing.
TEST(TestHTTPFile, TestListAuto) {
	ASSERT_FALSE(g_config_file_auto.empty());

	XrdSysLogger log;
	XrdOucEnv env;
	HTTPFileSystem fs(&log, g_config_file_auto.c_str(), &env);
	// The startup OPTIONS probe should have detected WebDAV support.
	ASSERT_EQ(flavorOf(fs, "/listdir"), RemoteFlavor::Webdav);

	auto entries = listDirectory(fs, "/listdir", env);
	ASSERT_EQ(entries.size(), 2u);
	ASSERT_EQ(entries.count("file_a.txt"), 1u);
	ASSERT_EQ(entries.count("subdir"), 1u);
}

// Two exports on one server: each path goes to its own export's URL, with
// the export's prefix removed, and each export lists with its own flavor.
TEST(TestHTTPFile, TestMultipleExports) {
	ASSERT_FALSE(g_config_file_multi.empty())
		<< "multi-export config file not provided by the test harness";

	XrdSysLogger log;
	XrdOucEnv env;
	HTTPFileSystem fs(&log, g_config_file_multi.c_str(), &env);
	ASSERT_EQ(fs.getExportCount(), 2u);
	EXPECT_EQ(flavorOf(fs, "/first"), RemoteFlavor::Http);
	EXPECT_EQ(flavorOf(fs, "/second"), RemoteFlavor::Webdav);

	struct stat si;
	ASSERT_EQ(fs.Stat("/first/hello_world.txt", &si, 0, &env), 0);
	EXPECT_EQ(si.st_size, 13);
	ASSERT_EQ(fs.Stat("/second/file_a.txt", &si, 0, &env), 0);
	EXPECT_EQ(si.st_size, 10);
	EXPECT_EQ(fs.Stat("/second/hello_world.txt", &si, 0, &env), -ENOENT);
	EXPECT_EQ(fs.Stat("/third/hello_world.txt", &si, 0, &env), -ENOENT);

	auto first = listDirectory(fs, "/first", env);
	ASSERT_EQ(first.size(), 1u);
	EXPECT_EQ(first.count("hello_world.txt"), 1u);

	auto second = listDirectory(fs, "/second", env);
	ASSERT_EQ(second.size(), 2u);
	EXPECT_EQ(second.count("file_a.txt"), 1u);
	EXPECT_EQ(second.count("subdir"), 1u);
}

// The explicit "http" flavor lists the same directory via the HTML index; the
// entries must match those seen over WebDAV.
TEST(TestHTTPFile, TestListHTTPFlavor) {
	XrdSysLogger log;
	XrdOucEnv env;
	HTTPFileSystem fs(&log, g_config_file.c_str(), &env);
	ASSERT_EQ(flavorOf(fs, "/listdir"), RemoteFlavor::Http);

	auto entries = listDirectory(fs, "/listdir", env);
	ASSERT_EQ(entries.size(), 2u);
	ASSERT_EQ(entries.count("file_a.txt"), 1u);
	ASSERT_EQ(entries.count("subdir"), 1u);
	EXPECT_TRUE(S_ISREG(entries["file_a.txt"].st_mode));
	EXPECT_TRUE(S_ISDIR(entries["subdir"].st_mode));
}

// XRootD only calls StatRet when the client asks for stat information with the
// listing (e.g. `xrdfs ls -l`); a plain listing must work without it.
TEST(TestHTTPFile, TestListWithoutStatRet) {
	XrdSysLogger log;
	XrdOucEnv env;
	HTTPFileSystem fs(&log, g_config_file.c_str(), &env);

	std::unique_ptr<XrdOssDF> fd(fs.newDir());
	ASSERT_EQ(fd->Opendir("/listdir", env), 0);

	std::vector<std::string> names;
	char buf[512];
	while (true) {
		auto n = fd->Readdir(buf, sizeof(buf));
		ASSERT_GE(n, 0);
		if (n == 0 || buf[0] == '\0') {
			break;
		}
		names.emplace_back(buf);
	}
	std::sort(names.begin(), names.end());
	ASSERT_EQ(names, (std::vector<std::string>{"file_a.txt", "subdir"}));
}

// An entry name that does not fit in the caller's buffer is rejected without
// writing to the buffer; a name that fits exactly is returned.
TEST(TestHTTPFile, TestListNameTooLong) {
	XrdSysLogger log;
	XrdOucEnv env;
	HTTPFileSystem fs(&log, g_config_file.c_str(), &env);

	// The only entry in /testdir; it needs name.size() + 1 bytes with its NUL.
	const std::string name = "hello_world.txt";
	char buf[64];

	{
		std::unique_ptr<XrdOssDF> fd(fs.newDir());
		ASSERT_EQ(fd->Opendir("/testdir", env), 0);
		memset(buf, 'X', sizeof(buf));
		ASSERT_EQ(fd->Readdir(buf, name.size()), -ENAMETOOLONG);
		EXPECT_TRUE(std::all_of(std::begin(buf), std::end(buf),
								[](char c) { return c == 'X'; }));
	}

	{
		std::unique_ptr<XrdOssDF> fd(fs.newDir());
		ASSERT_EQ(fd->Opendir("/testdir", env), 0);
		memset(buf, 'X', sizeof(buf));
		ASSERT_EQ(fd->Readdir(buf, name.size() + 1),
				  static_cast<int>(name.size()));
		EXPECT_EQ(name, buf);
	}
}

// Create a fresh directory and confirm it exists afterwards.
TEST(TestHTTPFile, TestMkdir) {
	XrdSysLogger log;
	XrdOucEnv env;
	HTTPFileSystem fs(&log, g_config_file.c_str(), &env);

	// The path should not exist before we create it.
	struct stat si;
	ASSERT_EQ(fs.Stat("/mkdir_test_dir/", &si, 0, &env), -ENOENT);

	ASSERT_EQ(fs.Mkdir("/mkdir_test_dir", 0755, 0, &env), 0);

	// After creation the path resolves as a directory (the trailing slash
	// tells the backend to treat it as one).
	ASSERT_EQ(fs.Stat("/mkdir_test_dir/", &si, 0, &env), 0);
	ASSERT_TRUE(S_ISDIR(si.st_mode));
}

// XRootD's MKCOL is idempotent: creating an existing directory succeeds
// rather than returning an error.
TEST(TestHTTPFile, TestMkdirAlreadyExists) {
	XrdSysLogger log;
	XrdOucEnv env;
	HTTPFileSystem fs(&log, g_config_file.c_str(), &env);

	ASSERT_EQ(fs.Mkdir("/mkdir_existing_dir", 0755, 0, &env), 0);
	// Creating it a second time must still succeed.
	ASSERT_EQ(fs.Mkdir("/mkdir_existing_dir", 0755, 0, &env), 0);
}

// Attempting to create a directory where a regular file already exists must
// fail with EEXIST (the server answers MKCOL with 405 Method Not Allowed).
TEST(TestHTTPFile, TestMkdirOverExistingFile) {
	XrdSysLogger log;
	XrdOucEnv env;
	HTTPFileSystem fs(&log, g_config_file.c_str(), &env);

	// Lay down a regular file first.
	std::unique_ptr<XrdOssDF> fh(fs.newFile());
	auto rc = fh->Open("/mkdir_conflict.txt", O_WRONLY | O_CREAT | O_TRUNC,
					   0644, env);
	ASSERT_EQ(rc, 0);
	const char payload[] = "not a directory";
	ASSERT_EQ(fh->Write(payload, 0, strlen(payload)),
			  static_cast<ssize_t>(strlen(payload)));
	ASSERT_EQ(fh->Close(), 0);

	ASSERT_EQ(fs.Mkdir("/mkdir_conflict.txt", 0755, 0, &env), -EEXIST);
}

// A multi-level path with missing intermediate parents is created in full;
// XRootD's MKCOL creates the parents on demand.
TEST(TestHTTPFile, TestMkdirNested) {
	XrdSysLogger log;
	XrdOucEnv env;
	HTTPFileSystem fs(&log, g_config_file.c_str(), &env);

	ASSERT_EQ(fs.Mkdir("/mkdir_parent/child/grandchild", 0755, 1, &env), 0);

	struct stat si;
	ASSERT_EQ(fs.Stat("/mkdir_parent/child/grandchild/", &si, 0, &env), 0);
	ASSERT_TRUE(S_ISDIR(si.st_mode));
	// The intermediate parent must exist as well.
	ASSERT_EQ(fs.Stat("/mkdir_parent/child/", &si, 0, &env), 0);
	ASSERT_TRUE(S_ISDIR(si.st_mode));
}

// End-to-end: a freshly created directory is usable as a container for a
// file that can subsequently be written and read back.
TEST(TestHTTPFile, TestMkdirThenWriteFile) {
	XrdSysLogger log;
	XrdOucEnv env;
	HTTPFileSystem fs(&log, g_config_file.c_str(), &env);

	ASSERT_EQ(fs.Mkdir("/mkdir_usable", 0755, 0, &env), 0);

	const char test_data[] = "contents inside a freshly made directory";
	const size_t data_size = strlen(test_data);

	std::unique_ptr<XrdOssDF> fh(fs.newFile());
	auto rc = fh->Open("/mkdir_usable/inside.txt", O_WRONLY | O_CREAT | O_TRUNC,
					   0644, env);
	ASSERT_EQ(rc, 0);
	ASSERT_EQ(fh->Write(test_data, 0, data_size),
			  static_cast<ssize_t>(data_size));
	ASSERT_EQ(fh->Close(), 0);

	struct stat si;
	rc = fs.Stat("/mkdir_usable/inside.txt", &si, 0, &env);
	ASSERT_EQ(rc, 0);
	ASSERT_EQ(si.st_size, data_size);

	std::unique_ptr<XrdOssDF> read_fh(fs.newFile());
	ASSERT_EQ(read_fh->Open("/mkdir_usable/inside.txt", O_RDONLY, 0700, env),
			  0);
	char read_buf[128];
	ASSERT_EQ(read_fh->Read(read_buf, 0, data_size),
			  static_cast<ssize_t>(data_size));
	ASSERT_EQ(memcmp(read_buf, test_data, data_size), 0);
	ASSERT_EQ(read_fh->Close(), 0);
}

TEST(TestHTTPFile, TestXfer) {
	XrdSysLogger log;
	HTTPFileSystem fs(&log, g_config_file.c_str(), nullptr);

	struct stat si;
	XrdOucEnv env;
	auto rc = fs.Stat("/testdir/hello_world.txt", &si, 0, &env);
	ASSERT_EQ(rc, 0);
	ASSERT_EQ(si.st_size, 13);

	std::unique_ptr<XrdOssDF> fh(fs.newFile());
	rc = fh->Open("/testdir/hello_world.txt", O_RDONLY, 0700, env);
	ASSERT_EQ(rc, 0);

	char buf[12];
	auto res = fh->Read(buf, 0, 12);
	ASSERT_EQ(res, 12);

	ASSERT_EQ(memcmp(buf, "Hello, World", 12), 0);

	ASSERT_EQ(fh->Close(), 0);
}

TEST(TestHTTPFile, TestWriteZeroByteFile) {
	XrdSysLogger log;
	HTTPFileSystem fs(&log, g_config_file.c_str(), nullptr);

	XrdOucEnv env;
	std::unique_ptr<XrdOssDF> fh(fs.newFile());
	// Create a 0-byte file
	auto rc =
		fh->Open("/empty_file.txt", O_WRONLY | O_CREAT | O_TRUNC, 0644, env);
	ASSERT_EQ(rc, 0);

	// Close the file immediately (0 bytes written)
	ASSERT_EQ(fh->Close(), 0);

	// Verify the file exists and has 0 size
	struct stat si;
	rc = fs.Stat("/empty_file.txt", &si, 0, &env);
	ASSERT_EQ(rc, 0);
	ASSERT_EQ(si.st_size, 0);
}

TEST(TestHTTPFile, TestWriteSmallFile) {
	XrdSysLogger log;
	HTTPFileSystem fs(&log, g_config_file.c_str(), nullptr);

	XrdOucEnv env;
	std::unique_ptr<XrdOssDF> fh(fs.newFile());

	// Create a small file
	auto rc =
		fh->Open("/test_write.txt", O_WRONLY | O_CREAT | O_TRUNC, 0644, env);
	ASSERT_EQ(rc, 0);

	// Write some test data
	const char test_data[] = "This is a test file for writing operations.";
	const size_t data_size = strlen(test_data);
	auto write_res = fh->Write(test_data, 0, data_size);
	ASSERT_EQ(write_res, static_cast<ssize_t>(data_size));

	ASSERT_EQ(fh->Close(), 0);

	// Verify the file was written correctly
	struct stat si;
	rc = fs.Stat("/test_write.txt", &si, 0, &env);
	ASSERT_EQ(rc, 0);
	ASSERT_EQ(si.st_size, data_size);

	// Read back the file to verify content
	std::unique_ptr<XrdOssDF> read_fh(fs.newFile());
	rc = read_fh->Open("/test_write.txt", O_RDONLY, 0700, env);
	ASSERT_EQ(rc, 0);

	char read_buf[256];
	auto read_res = read_fh->Read(read_buf, 0, data_size);
	ASSERT_EQ(read_res, static_cast<ssize_t>(data_size));
	ASSERT_EQ(memcmp(read_buf, test_data, data_size), 0);

	ASSERT_EQ(read_fh->Close(), 0);
}

TEST(TestHTTPFile, TestWriteLargeFile) {
	XrdSysLogger log;
	HTTPFileSystem fs(&log, g_config_file.c_str(), nullptr);

	XrdOucEnv env;
	std::unique_ptr<XrdOssDF> fh(fs.newFile());

	// Create a large file (2 MB)
	auto rc = fh->Open("/test_large_file.txt", O_WRONLY | O_CREAT | O_TRUNC,
					   0644, env);
	ASSERT_EQ(rc, 0);

	// Generate 2 MB of test data
	const size_t file_size = 2 * 1024 * 1024; // 2 MB
	std::vector<char> test_data(file_size);
	// Fill with a repeating pattern for easy verification
	for (size_t i = 0; i < file_size; i++) {
		test_data[i] = static_cast<char>(i % 256);
	}

	// Write the data in chunks to test streaming upload
	const size_t chunk_size = 64 * 1024; // 64 KB chunks
	size_t total_written = 0;

	for (size_t offset = 0; offset < file_size; offset += chunk_size) {
		size_t current_chunk_size = std::min(chunk_size, file_size - offset);
		auto write_res =
			fh->Write(&test_data[offset], offset, current_chunk_size);
		ASSERT_EQ(write_res, static_cast<ssize_t>(current_chunk_size));
		total_written += current_chunk_size;
	}

	ASSERT_EQ(total_written, file_size);
	ASSERT_EQ(fh->Close(), 0);

	// Verify the file was written correctly
	struct stat si;
	rc = fs.Stat("/test_large_file.txt", &si, 0, &env);
	ASSERT_EQ(rc, 0);
	ASSERT_EQ(si.st_size, file_size);

	// Read back the file to verify content
	std::unique_ptr<XrdOssDF> read_fh(fs.newFile());
	rc = read_fh->Open("/test_large_file.txt", O_RDONLY, 0700, env);
	ASSERT_EQ(rc, 0);

	// Read the data in chunks
	std::vector<char> read_buf(file_size);
	size_t total_read = 0;

	for (size_t offset = 0; offset < file_size; offset += chunk_size) {
		size_t current_chunk_size = std::min(chunk_size, file_size - offset);
		auto read_res =
			read_fh->Read(&read_buf[offset], offset, current_chunk_size);
		ASSERT_EQ(read_res, static_cast<ssize_t>(current_chunk_size));
		total_read += current_chunk_size;
	}

	ASSERT_EQ(total_read, file_size);
	ASSERT_EQ(memcmp(read_buf.data(), test_data.data(), file_size), 0);

	ASSERT_EQ(read_fh->Close(), 0);
}

class TestHTTPRequest : public HTTPRequest {
  public:
	XrdSysLogger log{};
	XrdSysError err{&log, "TestHTTPRequest"};

	TestHTTPRequest(const std::string &url) : HTTPRequest(url, err, nullptr) {}
};

TEST(TestHTTPParseProtocol, Test1) {
	const std::string httpURL = "https://my-test-url.com:443";
	TestHTTPRequest req{httpURL};

	// Test parsing of https
	std::string protocol;
	req.parseProtocol("https://my-test-url.com:443", protocol);
	ASSERT_EQ(protocol, "https");

	// Test parsing for http
	req.parseProtocol("http://my-test-url.com:443", protocol);
	ASSERT_EQ(protocol, "http");
}

void segfaultHandler(int sig) {
	void *array[20];
	size_t size;

	// Get void*'s for all entries on the stack
	size = backtrace(array, 20);

	// Print stack trace to stderr
	fprintf(stderr, "Error: signal %d:\n", sig);
	backtrace_symbols_fd(array, size, STDERR_FILENO);

	exit(1);
}

int main(int argc, char **argv) {

	::testing::InitGoogleTest(&argc, argv);

	setenv("XRDINSTANCE", "xrootd", 1);
	parseEnvFile();

	auto logger = new XrdSysLogger(2, 0);
	auto log = new XrdSysError(logger, "curl_");
	HTTPRequest::Init(*log);

	return RUN_ALL_TESTS();
}
