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

#include "../src/S3Commands.hh"
#include "../src/S3FileSystem.hh"
#include "../src/stl_string_utils.hh"
#include "s3_tests_common.hh"

#include <XrdOuc/XrdOucEnv.hh>
#include <XrdSys/XrdSysError.hh>
#include <gtest/gtest.h>

class TestAmazonRequest : public AmazonRequest {
  public:
	XrdSysLogger log{};
	XrdSysError err{&log, "TestS3CommandsLog"};

	TestAmazonRequest(const std::string &url, const std::string &akf,
					  const std::string &skf, const std::string &bucket,
					  const std::string &object, const std::string &path,
					  int sigVersion)
		: AmazonRequest(url, akf, skf, bucket, object, path, sigVersion, err) {}

	// For getting access to otherwise-protected members
	std::string getHostUrl() const { return hostUrl; }
};

TEST(TestS3URLGeneration, Test1) {
	const std::string serviceUrl = "https://s3-service.com:443";
	const std::string b = "test-bucket";
	const std::string o = "test-object";

	// Test path-style URL generation
	TestAmazonRequest pathReq{serviceUrl, "akf", "skf", b, o, "path", 4};
	std::string generatedHostUrl = pathReq.getHostUrl();
	ASSERT_EQ(generatedHostUrl,
			  "https://s3-service.com:443/test-bucket/test-object")
		<< "generatedURL: " << generatedHostUrl;

	// Test virtual-style URL generation
	TestAmazonRequest virtReq{serviceUrl, "akf", "skf", b, o, "virtual", 4};
	generatedHostUrl = virtReq.getHostUrl();
	ASSERT_EQ(generatedHostUrl,
			  "https://test-bucket.s3-service.com:443/test-object");

	// Test path-style with empty bucket (which we use for exporting an entire
	// endpoint)
	TestAmazonRequest pathReqNoBucket{serviceUrl, "akf",  "skf", "",
									  o,		  "path", 4};
	generatedHostUrl = pathReqNoBucket.getHostUrl();
	ASSERT_EQ(generatedHostUrl, "https://s3-service.com:443/test-object");
}

class FileSystemS3VirtualBucket : public FileSystemFixtureBase {
  protected:
	virtual std::string GetConfig() override {
		return R"(
s3.begin
s3.path_name        /test
s3.bucket_name      genome-browser
s3.service_name     s3.amazonaws.com
s3.region           us-east-1
s3.service_url      https://s3.us-east-1.amazonaws.com
s3.url_style        virtual
s3.end
)";
	}
};

class FileSystemS3VirtualNoBucket : public FileSystemFixtureBase {
  protected:
	virtual std::string GetConfig() override {
		return R"(
s3.begin
s3.path_name        /test
s3.service_name     s3.amazonaws.com
s3.region           us-east-1
s3.service_url      https://s3.us-east-1.amazonaws.com
s3.url_style        virtual
s3.end
)";
	}
};

class FileSystemS3PathBucket : public FileSystemFixtureBase {
  protected:
	virtual std::string GetConfig() override {
		return R"(
s3.begin
s3.path_name        /test
s3.service_name     s3.amazonaws.com
s3.region           us-east-1
s3.bucket_name      genome-browser
s3.service_url      https://s3.us-east-1.amazonaws.com
s3.url_style        path
s3.end
)";
	}
};

class FileSystemS3PathNoBucket : public FileSystemFixtureBase {
  protected:
	virtual std::string GetConfig() override {
		return R"(
s3.begin
s3.path_name        /test
s3.service_name     s3.amazonaws.com
s3.region           us-east-1
s3.service_url      https://s3.us-east-1.amazonaws.com
s3.url_style        path
s3.end
)";
	}
};

// Regression test for when the service_url ends in a `/`
class FileSystemS3PathBucketSlash : public FileSystemFixtureBase {
  protected:
	virtual std::string GetConfig() override {
		return R"(
s3.begin
s3.path_name        /test
s3.service_name     s3.amazonaws.com
s3.region           us-east-1
s3.bucket_name      genome-browser
s3.service_url      https://s3.us-east-1.amazonaws.com/
s3.url_style        path
s3.end
)";
	}
};

// The listed directory is in a public bucket we do not control, and its
// owner edits these files from time to time.  Rather than pin their sizes,
// check that the size each listing entry reports matches a Stat of the same
// object, which exercises the listing parser without depending on content.
void ExpectListedSizeMatchesStat(S3FileSystem &fs, const std::string &dirname,
								 const std::string &name,
								 const struct stat &listed) {
	auto path = dirname;
	if (path.empty() || path.back() != '/') {
		path += '/';
	}
	path += name;
	struct stat statted;
	auto rv = fs.Stat(path.c_str(), &statted);
	ASSERT_EQ(rv, 0) << "Failed to stat " << path << " (" << strerror(-rv)
					 << ")";
	ASSERT_GT(listed.st_size, 0) << "Listing reported no size for " << path;
	ASSERT_EQ(listed.st_size, statted.st_size)
		<< "Listing and stat disagree on the size of " << path;
}

void TestDirectoryContents(S3FileSystem &fs, const std::string &dirname) {
	std::unique_ptr<XrdOssDF> dir(fs.newDir());
	ASSERT_TRUE(dir);

	XrdOucEnv env;
	auto rv = dir->Opendir(dirname.c_str(), env);
	ASSERT_EQ(rv, 0);

	struct stat buf;
	ASSERT_EQ(dir->StatRet(&buf), 0);

	std::vector<char> name;
	name.resize(255);

	rv = dir->Readdir(&name[0], 255);
	ASSERT_EQ(rv, 0);
	ASSERT_EQ(std::string(&name[0]), "cellbrowser.json.bak");
	ASSERT_EQ(buf.st_mode & S_IFREG,
			  static_cast<decltype(buf.st_mode)>(S_IFREG));
	ExpectListedSizeMatchesStat(fs, dirname, "cellbrowser.json.bak", buf);

	rv = dir->Readdir(&name[0], 255);
	ASSERT_EQ(rv, 0);
	ASSERT_EQ(std::string(&name[0]), "dataset.json");
	ASSERT_EQ(buf.st_mode & S_IFREG,
			  static_cast<decltype(buf.st_mode)>(S_IFREG));
	ExpectListedSizeMatchesStat(fs, dirname, "dataset.json", buf);

	rv = dir->Readdir(&name[0], 255);
	ASSERT_EQ(rv, 0);
	ASSERT_EQ(std::string(&name[0]), "desc.json");
	ASSERT_EQ(buf.st_mode & S_IFREG,
			  static_cast<decltype(buf.st_mode)>(S_IFREG));
	ExpectListedSizeMatchesStat(fs, dirname, "desc.json", buf);

	rv = dir->Readdir(&name[0], 255);
	ASSERT_EQ(rv, 0);
	ASSERT_EQ(std::string(&name[0]), "all");
	ASSERT_EQ(buf.st_mode & S_IFDIR,
			  static_cast<decltype(buf.st_mode)>(S_IFDIR));

	rv = dir->Readdir(&name[0], 255);
	ASSERT_EQ(rv, 0);
	ASSERT_EQ(std::string(&name[0]), "by-organ");
	ASSERT_EQ(buf.st_mode & S_IFDIR,
			  static_cast<decltype(buf.st_mode)>(S_IFDIR));

	rv = dir->Readdir(&name[0], 255);
	ASSERT_EQ(rv, 0);
	ASSERT_EQ(std::string(&name[0]), "func-compart");
	ASSERT_EQ(buf.st_mode & S_IFDIR,
			  static_cast<decltype(buf.st_mode)>(S_IFDIR));

	rv = dir->Readdir(&name[0], 255);
	ASSERT_EQ(rv, 0);
	ASSERT_EQ(std::string(&name[0]), "");

	ASSERT_EQ(dir->Close(), 0);
}

TEST_F(FileSystemS3VirtualBucket, Create) {
	EXPECT_NO_THROW(
		{ S3FileSystem fs(m_log.get(), m_configfn.c_str(), nullptr); });
}

TEST_F(FileSystemS3VirtualBucket, Stat) {
	S3FileSystem fs(m_log.get(), m_configfn.c_str(), nullptr);
	struct stat buff;
	auto rv = fs.Stat("/test/cells/tabula-sapiens/cellbrowser.json.bak", &buff);
	ASSERT_EQ(rv, 0) << "Failed to stat AWS bucket (" << strerror(-rv) << ")";
}

TEST_F(FileSystemS3VirtualBucket, List) {
	S3FileSystem fs(m_log.get(), m_configfn.c_str(), nullptr);
	TestDirectoryContents(fs, "/test/cells/tabula-sapiens");
}

TEST_F(FileSystemS3VirtualNoBucket, Stat) {
	S3FileSystem fs(m_log.get(), m_configfn.c_str(), nullptr);
	struct stat buff;
	auto rv = fs.Stat(
		"/test/genome-browser/cells/tabula-sapiens/cellbrowser.json.bak",
		&buff);
	ASSERT_EQ(rv, 0) << "Failed to stat AWS bucket (" << strerror(-rv) << ")";
}

TEST_F(FileSystemS3VirtualNoBucket, List) {
	S3FileSystem fs(m_log.get(), m_configfn.c_str(), nullptr);
	TestDirectoryContents(fs, "/test/genome-browser/cells/tabula-sapiens");
}

TEST_F(FileSystemS3PathBucket, Stat) {
	S3FileSystem fs(m_log.get(), m_configfn.c_str(), nullptr);
	struct stat buff;
	auto rv = fs.Stat("/test/cells/tabula-sapiens/cellbrowser.json.bak", &buff);
	ASSERT_EQ(rv, 0) << "Failed to stat AWS bucket (" << strerror(-rv) << ")";
}

TEST_F(FileSystemS3PathBucket, List) {
	S3FileSystem fs(m_log.get(), m_configfn.c_str(), nullptr);
	TestDirectoryContents(fs, "/test/cells/tabula-sapiens");
}

TEST_F(FileSystemS3PathNoBucket, Stat) {
	S3FileSystem fs(m_log.get(), m_configfn.c_str(), nullptr);
	struct stat buff;
	auto rv = fs.Stat(
		"/test/genome-browser/cells/tabula-sapiens/cellbrowser.json.bak",
		&buff);
	ASSERT_EQ(rv, 0) << "Failed to stat AWS bucket (" << strerror(-rv) << ")";
}

TEST_F(FileSystemS3PathNoBucket, List) {
	S3FileSystem fs(m_log.get(), m_configfn.c_str(), nullptr);
	TestDirectoryContents(fs, "/test/genome-browser/cells/tabula-sapiens/");
}

TEST_F(FileSystemS3PathBucketSlash, Stat) {
	S3FileSystem fs(m_log.get(), m_configfn.c_str(), nullptr);
	struct stat buff;
	auto rv = fs.Stat("/test/cells/tabula-sapiens/cellbrowser.json.bak", &buff);
	ASSERT_EQ(rv, 0) << "Failed to stat AWS bucket (" << strerror(-rv) << ")";
}

TEST_F(FileSystemS3PathBucketSlash, List) {
	S3FileSystem fs(m_log.get(), m_configfn.c_str(), nullptr);
	TestDirectoryContents(fs, "/test/cells/tabula-sapiens");
}

// ---------------------------------------------------------------------------
// urlquote / urlunquote round-trip and correctness tests
// ---------------------------------------------------------------------------

TEST(UrlEncoding, QuoteProducesUppercaseHex) {
	// Space should become %20, not %32 (which was the old decimal bug)
	auto result = urlquote("hello world");
	EXPECT_EQ(result, "hello%20world");
}

TEST(UrlEncoding, QuotePreservesUnreservedChars) {
	// Letters, digits, and _.-~/ should pass through unchanged
	std::string unreserved = "abcXYZ019_.-~/";
	EXPECT_EQ(urlquote(unreserved), unreserved);
}

TEST(UrlEncoding, QuoteEncodesSpecialChars) {
	EXPECT_EQ(urlquote("a&b<c>d"), "a%26b%3Cc%3Ed");
}

TEST(UrlEncoding, UnquoteDecodesPercents) {
	EXPECT_EQ(urlunquote("hello%20world"), "hello world");
	EXPECT_EQ(urlunquote("foo%2Fbar"), "foo/bar");
	EXPECT_EQ(urlunquote("%26%3C%3E"), "&<>");
}

TEST(UrlEncoding, UnquoteLowerAndUpperHex) {
	EXPECT_EQ(urlunquote("%2f"), "/");
	EXPECT_EQ(urlunquote("%2F"), "/");
}

TEST(UrlEncoding, UnquotePassesThroughInvalidSequences) {
	// Incomplete percent sequence at end of string
	EXPECT_EQ(urlunquote("abc%2"), "abc%2");
	// Invalid hex chars
	EXPECT_EQ(urlunquote("abc%GG"), "abc%GG");
	// Bare percent
	EXPECT_EQ(urlunquote("100%"), "100%");
}

TEST(UrlEncoding, RoundTrip) {
	std::string original = "path/to/file with spaces & ampersands.txt";
	EXPECT_EQ(urlunquote(urlquote(original)), original);
}

// ---------------------------------------------------------------------------
// ParseListBucketResult tests
// ---------------------------------------------------------------------------

// parseHttpDate must not depend on the local time zone; on macOS, strptime's
// %Z would shift the result by the local UTC offset.
TEST(HttpDate, ParsesIndependentOfLocalTimeZone) {
	const char *old_tz = getenv("TZ");
	std::string saved = old_tz ? old_tz : "";
	setenv("TZ", "America/Chicago", 1);
	tzset();

	time_t result = 0;
	EXPECT_TRUE(parseHttpDate("Sun, 06 Nov 1994 08:49:37 GMT", result));
	EXPECT_EQ(result, 784111777);

	result = 42;
	EXPECT_FALSE(parseHttpDate("Sun, 06 Nov 1994 08:49:37", result));
	EXPECT_FALSE(parseHttpDate("Sun, 06 Nov 1994 08:49:37 GMT junk", result));
	EXPECT_FALSE(parseHttpDate("1994-11-06T08:49:37Z", result));
	EXPECT_FALSE(parseHttpDate("", result));
	EXPECT_EQ(result, 42);

	if (old_tz) {
		setenv("TZ", saved.c_str(), 1);
	} else {
		unsetenv("TZ");
	}
	tzset();
}

TEST(S3ListParsing, BasicKeysAndPrefixes) {
	std::string xml = R"(<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>testfolder/file1.txt</Key>
    <Size>42</Size>
  </Contents>
  <Contents>
    <Key>testfolder/file2.txt</Key>
    <Size>100</Size>
  </Contents>
  <CommonPrefixes>
    <Prefix>testfolder/subdir/</Prefix>
  </CommonPrefixes>
</ListBucketResult>)";

	std::vector<S3ObjectInfo> objs;
	std::vector<std::string> prefixes;
	std::string ct, err;
	ASSERT_TRUE(
		AmazonS3List::ParseListBucketResult(xml, objs, prefixes, ct, err))
		<< err;
	ASSERT_EQ(objs.size(), 2);
	EXPECT_EQ(objs[0].m_key, "testfolder/file1.txt");
	EXPECT_EQ(objs[0].m_size, 42);
	EXPECT_EQ(objs[1].m_key, "testfolder/file2.txt");
	EXPECT_EQ(objs[1].m_size, 100);
	ASSERT_EQ(prefixes.size(), 1);
	EXPECT_EQ(prefixes[0], "testfolder/subdir/");
	EXPECT_TRUE(ct.empty());
}

TEST(S3ListParsing, LastModified) {
	std::string xml = R"(<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>dir/with_fraction.txt</Key>
    <LastModified>2023-08-21T11:02:53.058Z</LastModified>
    <ETag>&#34;9af2f8218b150c351ad802c6f3d66abe&#34;</ETag>
    <Size>1</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>
  <Contents>
    <Key>dir/no_fraction.txt</Key>
    <LastModified>2023-07-17T11:02:19Z</LastModified>
    <Size>2</Size>
  </Contents>
  <Contents>
    <Key>dir/nanoseconds.txt</Key>
    <LastModified>2023-08-21T11:02:53.123456789Z</LastModified>
    <Size>3</Size>
  </Contents>
  <Contents>
    <Key>dir/offset.txt</Key>
    <LastModified>2023-08-21T13:32:53.5+02:30</LastModified>
    <Size>4</Size>
  </Contents>
  <Contents>
    <Key>dir/negative_offset.txt</Key>
    <LastModified>2023-08-21T06:02:53-0500</LastModified>
    <Size>5</Size>
  </Contents>
  <Contents>
    <Key>dir/missing.txt</Key>
    <Size>6</Size>
  </Contents>
  <Contents>
    <Key>dir/garbage.txt</Key>
    <LastModified>yesterday</LastModified>
    <Size>7</Size>
  </Contents>
  <Contents>
    <Key>dir/no_zone.txt</Key>
    <LastModified>2023-08-21T11:02:53</LastModified>
    <Size>8</Size>
  </Contents>
  <Contents>
    <Key>dir/trailing.txt</Key>
    <LastModified>2023-08-21T11:02:53Zjunk</LastModified>
    <Size>9</Size>
  </Contents>
  <Contents>
    <Key>dir/empty_fraction.txt</Key>
    <LastModified>2023-08-21T11:02:53.Z</LastModified>
    <Size>10</Size>
  </Contents>
</ListBucketResult>)";

	std::vector<S3ObjectInfo> objs;
	std::vector<std::string> prefixes;
	std::string ct, err;
	ASSERT_TRUE(
		AmazonS3List::ParseListBucketResult(xml, objs, prefixes, ct, err))
		<< err;
	ASSERT_EQ(objs.size(), 10);
	EXPECT_EQ(objs[0].m_last_modified, 1692615773);
	EXPECT_EQ(objs[1].m_last_modified, 1689591739);
	EXPECT_EQ(objs[2].m_last_modified, 1692615773);
	EXPECT_EQ(objs[3].m_last_modified, 1692615773);
	EXPECT_EQ(objs[4].m_last_modified, 1692615773);
	for (size_t idx = 5; idx < objs.size(); idx++) {
		EXPECT_EQ(objs[idx].m_last_modified, 0) << objs[idx].m_key;
	}
}

TEST(S3ListParsing, DecodesUrlEncodedKeysAndPrefixes) {
	// Simulates encoding-type=url response from S3 where keys/prefixes
	// contain percent-encoded characters
	std::string xml = R"(<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>testfolder%2Ffile%201.txt</Key>
    <Size>42</Size>
  </Contents>
  <CommonPrefixes>
    <Prefix>testfolder%2Fsubdir%2F</Prefix>
  </CommonPrefixes>
</ListBucketResult>)";

	std::vector<S3ObjectInfo> objs;
	std::vector<std::string> prefixes;
	std::string ct, err;
	ASSERT_TRUE(
		AmazonS3List::ParseListBucketResult(xml, objs, prefixes, ct, err))
		<< err;
	ASSERT_EQ(objs.size(), 1);
	EXPECT_EQ(objs[0].m_key, "testfolder/file 1.txt");
	ASSERT_EQ(prefixes.size(), 1);
	EXPECT_EQ(prefixes[0], "testfolder/subdir/");
}

TEST(S3ListParsing, ContinuationToken) {
	std::string xml = R"(<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>abc123</NextContinuationToken>
  <Contents>
    <Key>foo/bar.txt</Key>
    <Size>10</Size>
  </Contents>
</ListBucketResult>)";

	std::vector<S3ObjectInfo> objs;
	std::vector<std::string> prefixes;
	std::string ct, err;
	ASSERT_TRUE(
		AmazonS3List::ParseListBucketResult(xml, objs, prefixes, ct, err))
		<< err;
	EXPECT_EQ(ct, "abc123");
}

TEST(S3ListParsing, DecodesUrlEncodedContinuationToken) {
	std::string xml = R"(<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>path%2Fto%2Fkey</NextContinuationToken>
  <Contents>
    <Key>foo/bar.txt</Key>
    <Size>10</Size>
  </Contents>
</ListBucketResult>)";

	std::vector<S3ObjectInfo> objs;
	std::vector<std::string> prefixes;
	std::string ct, err;
	ASSERT_TRUE(
		AmazonS3List::ParseListBucketResult(xml, objs, prefixes, ct, err))
		<< err;
	EXPECT_EQ(ct, "path/to/key");
}

TEST(S3ListParsing, ContinuationTokenClearedWhenNotTruncated) {
	std::string xml = R"(<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <IsTruncated>false</IsTruncated>
  <NextContinuationToken>leftover</NextContinuationToken>
  <Contents>
    <Key>obj</Key>
    <Size>1</Size>
  </Contents>
</ListBucketResult>)";

	std::vector<S3ObjectInfo> objs;
	std::vector<std::string> prefixes;
	std::string ct, err;
	ASSERT_TRUE(
		AmazonS3List::ParseListBucketResult(xml, objs, prefixes, ct, err))
		<< err;
	EXPECT_TRUE(ct.empty());
}

TEST(S3ListParsing, InvalidXml) {
	std::string xml = "this is not xml at all";
	std::vector<S3ObjectInfo> objs;
	std::vector<std::string> prefixes;
	std::string ct, err;
	EXPECT_FALSE(
		AmazonS3List::ParseListBucketResult(xml, objs, prefixes, ct, err));
	EXPECT_FALSE(err.empty());
}

TEST(S3ListParsing, WrongRootElement) {
	std::string xml = R"(<?xml version="1.0"?>
<Error><Code>NoSuchBucket</Code></Error>)";
	std::vector<S3ObjectInfo> objs;
	std::vector<std::string> prefixes;
	std::string ct, err;
	EXPECT_FALSE(
		AmazonS3List::ParseListBucketResult(xml, objs, prefixes, ct, err));
	EXPECT_NE(err.find("ListBucketResult"), std::string::npos);
}

int main(int argc, char **argv) {
	auto logger = new XrdSysLogger(2, 0);
	auto log = new XrdSysError(logger, "curl_");
	AmazonRequest::Init(*log);
	::testing::InitGoogleTest(&argc, argv);
	return RUN_ALL_TESTS();
}
