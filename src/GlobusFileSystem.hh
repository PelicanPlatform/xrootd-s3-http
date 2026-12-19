/***************************************************************
 *
 * Copyright (C) 2025, Pelican Project, Morgridge Institute for Research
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

#pragma once

#include "ExportConfig.hh"
#include "TokenFile.hh"

#include <XrdOss/XrdOssWrapper.hh>
#include <XrdOuc/XrdOucStream.hh>
#include <XrdSys/XrdSysError.hh>

#include <memory>
#include <string>

// One export: the paths under one prefix, served from one directory of a
// Globus collection.
class GlobusExport {
  public:
	GlobusExport(XrdSysError &log, std::string storage_prefix,
				 const std::string &endpoint_path,
				 const std::string &transfer_url_base,
				 const std::string &transfer_token_file);

	// The prefix of the paths this export serves, in the form
	// NormalizeExportPrefix() gives.
	const std::string &getStoragePrefix() const { return m_storage_prefix; }
	const TokenFile *getTransferToken() const { return &m_transfer_token; }

	// Methods to get operation-specific URLs
	const std::string getLsUrl(const std::string &relative_path = "") const;
	const std::string getStatUrl(const std::string &relative_path = "") const;
	const std::string getMkdirUrl() const;

	// The path on the collection of a path relative to this export.
	std::string buildEndpointPath(const std::string &relative_path) const;

  private:
	const std::string
	getOperationUrl(const std::string &operation,
					const std::string &relative_path = "") const;

	const std::string m_storage_prefix;
	std::string m_endpoint_path;
	std::string m_transfer_url;
	TokenFile m_transfer_token;
};

class GlobusFileSystem : public XrdOssWrapper {
  public:
	GlobusFileSystem(XrdOss *oss, XrdSysLogger *lp, const char *configfn,
					 XrdOucEnv *envP);
	virtual ~GlobusFileSystem();

	virtual bool Config(XrdSysLogger *lp, const char *configfn);

	XrdOssDF *newDir(const char *user = 0) override;
	XrdOssDF *newFile(const char *user = 0) override;
	int Chmod(const char *path, mode_t mode, XrdOucEnv *env = 0) override {
		return -ENOSYS;
	}
	int Rename(const char *oPath, const char *nPath, XrdOucEnv *oEnvP = 0,
			   XrdOucEnv *nEnvP = 0) override {
		return -ENOSYS;
	}
	int Stat(const char *path, struct stat *buff, int opts = 0,
			 XrdOucEnv *env = 0) override;
	int Mkdir(const char *path, mode_t mode, int mkpath = 0,
			  XrdOucEnv *env = 0) override;
	int StatFS(const char *path, char *buff, int &blen,
			   XrdOucEnv *env = 0) override {
		return -ENOSYS;
	}
	int StatLS(XrdOucEnv &env, const char *path, char *buff,
			   int &blen) override {
		return -ENOSYS;
	}
	int StatPF(const char *path, struct stat *buff, int opts) override {
		return -ENOSYS;
	}
	int StatPF(const char *path, struct stat *buff) override { return -ENOSYS; }
	int StatVS(XrdOssVSInfo *vsP, const char *sname = 0,
			   int updt = 0) override {
		return -ENOSYS;
	}
	int StatXA(const char *path, char *buff, int &blen,
			   XrdOucEnv *env = 0) override {
		return -ENOSYS;
	}
	int StatXP(const char *path, unsigned long long &attr,
			   XrdOucEnv *env = 0) override {
		return -ENOSYS;
	}
	int Truncate(const char *path, unsigned long long fsize,
				 XrdOucEnv *env = 0) override {
		return -ENOSYS;
	}
	int Unlink(const char *path, int Opts = 0, XrdOucEnv *env = 0) override;

	// Find the export serving `path` and set `relative_path` to the rest of
	// the path, starting with '/'.  Returns nullptr if no export serves the
	// path.
	const GlobusExport *ResolvePath(const char *path,
									std::string &relative_path) const;
	size_t getExportCount() const { return m_exports.size(); }

	// Static utility method for parsing timestamps
	static time_t parseTimestamp(const std::string &last_modified);

  protected:
	bool handle_required_config(const std::string &name_from_config,
								const char *desired_name,
								const std::string &source, std::string &target);

  private:
	// Build an export from its settings and add it; false if they are invalid.
	bool AddExport(const ExportSettings &settings);

	XrdOss *m_oss;
	XrdSysError m_log;

	ExportTable<GlobusExport> m_exports;
};
