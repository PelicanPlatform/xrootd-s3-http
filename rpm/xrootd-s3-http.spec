Name:		xrootd-s3-http
Version:        0.7.0
Release:        1%{?dist}
Summary:        S3/HTTP/Globus filesystem plugins for xrootd

License:        Apache-2.0
URL:            https://github.com/PelicanPlatform/%{name}
Source0:        %{url}/archive/refs/tags/v%{version}/%{name}-%{version}.tar.gz

%bcond_with xrootd6


BuildRequires: cmake3
BuildRequires: gcc-c++
BuildRequires: make
%if %{with xrootd6}
BuildRequires: xrootd-server-devel >= 1:6, xrootd-server-devel < 1:7
%else
BuildRequires: xrootd-server-devel >= 1:5.9, xrootd-server-devel < 1:6
%endif
BuildRequires: libcurl-devel
BuildRequires: openssl-devel
BuildRequires: tinyxml2-devel
BuildRequires: nlohmann-json-devel

Requires: xrootd-server

%description
%{summary}

%prep
%setup -q

%if 0%{?el8}
# el8 does in-source builds by default; turn that off to match what newer ELs do
%global __cmake_in_source_build %{nil}
%endif

%build
%cmake . -DCMAKE_BUILD_TYPE=RelWithDebInfo -DXROOTD_EXTERNAL_TINYXML2=ON
%cmake_build

%install
%cmake_install
rm %{buildroot}%{_libdir}/libXrdPelicanHttpCore.so

%files
%{_libdir}/libXrdAccDeadlock-*.so
%{_libdir}/libXrdAccHttpCallout-*.so
%{_libdir}/libXrdPelicanHttpCore.so.*
%{_libdir}/libXrdHTTPServer-*.so
%{_libdir}/libXrdS3-*.so
%{_libdir}/libXrdOssDeadlock-*.so
%{_libdir}/libXrdOssHttp-*.so
%{_libdir}/libXrdOssGlobus-*.so
%{_libdir}/libXrdOssS3-*.so
%{_libdir}/libXrdOssFilter-*.so
%{_libdir}/libXrdOssPosc-*.so
%{_libdir}/libXrdN2NPrefix-*.so
%doc README.md
%license LICENSE

%changelog
* Sun Dec 20 2026 Brian Bockelman <bbockelman@morgridge.org> - 0.7.0-1
- Serve multiple exports from the HTTP and Globus plugins
- Mark plugin libraries with the features they support
- POSC: per-export staging directories (posc.export)
- POSC: put each user's staging directory directly under the POSC directory
- POSC: refuse renames into the POSC directory
- Create a zero-length S3 object when opened with O_TRUNC
- Report S3 object modification times in listings and stat

* Sat Dec 19 2026 Mátyás Selmeci <mselmeci@wisc.edu> - 0.6.10-2
- Simplify spec file

* Mon Nov 23 2026 Mátyás Selmeci <mselmeci@wisc.edu> - 0.6.10-1
- Make deadlock test setup xrootd-version agnostic
- Handle too long directory names

* Mon Jul 13 2026 Mátyás Selmeci <mselmeci@wisc.edu> - 0.6.9-1
- Add WebDAV (PROPFIND) directory listing with OPTIONS auto-detection
- Implement Mkdir in HTTPFileSystem via WebDAV MKCOL
- Add deadlock detection plugin for XRootD OSS and authorization operations
- Add XrdAccHttpCallout plugin for HTTP-based authorization callouts
- Fix s3_Statistics log messages ignoring s3.trace level

* Tue May 26 2026 Mátyás Selmeci <mselmeci@wisc.edu> - 0.6.8-1
- Drop noisy s3_Statistics log messages

* Fri Apr 24 2026 Justin Hiemstra <jhiemstra@wisc.edu> - 0.6.7-1
- Fix S3 listing bug that broke object paths in downstream XML consumers

* Tue Mar 31 2026 Justin Hiemstra <jhiemstra@wisc.edu> - 0.6.6-1
- Add configurable bypass prefixes for POSC plugin
- Fix linked-list cycle bug in POSC open-file tracking
- Fix use-after-free in POSC expiry thread lifecycle
- Support mkdir for Globus OSS plugin
- Create intermediate parent directories on upload to missing paths

* Fri Feb 20 2026 Mátyás Selmeci <mselmeci@wisc.edu> - 0.6.5-1
- Build on EL8

* Wed Feb 04 2026 Patrick Brophy <patrick.brophy2@gmail.com> - 0.6.4-1
- Fixed return code of POSC plugin when rename fails during Close() operation

* Mon Jan 26 2026 Patrick Brophy <patrick.brophy2@gmail.com> - 0.6.3-1
- Fixed crash when copying XrdSecEntity in POSC plugin
- Fixed parallel runs of POSC tests
- Fixed definition of libXrdPelicanHttpCore

* Wed Jan 14 2026 Patrick Brophy <patrick.brophy2@gmail.com> - 0.6.1-1
- POSC plugin now creates parent directory when missing

* Mon Jan 05 2026 Patrick Brophy <patrick.brophy2@gmail.com> - 0.6.0-1
- Fix some race conditions with the Globus plugin.
- Package the new libXrdPelicanHttpCore shared object which addresses the above.
- Add file size verification to POSC plugin to prevent incomplete uploads
- New XRootD Name2Name plugin to perform path prefix substitution

* Fri Oct 24 2025 Brian Bockelman <bbockelman@morgridge.org> - 0.5.3-1
- Fix directory listings for the POSC filtering plugin.

* Thu Oct 2 2025 Justin Hiemstra <jhiemstra@wisc.edu> - 0.5.2-1
- Fix download buffers that could try reading past the end of the file

* Wed Aug 27 2025 Brian Bockelman <bbockelman@morgridge.org> - 0.5.1-1
- Minor build fixes for a wider set of platforms.
- Ensure unit tests can succeed even when running without network connectivity
- Bump user agent version (forgotten in 0.5.0).

* Wed Jul 30 2025 William Jiang <whjiang@wisc.edu> - 0.5.0-1
- Add support for Globus endpoints (reads, writes, listings)
- Add support for HTTP writes
- Add new "Persist on Successful Close" (POSC) plugin to prevent files being
  uploaded from being visible in the namespace.
- The HTTP OSS plugin can do file listings based on generated directories.

* Fri May 30 2025 Brian Bockelman <bbockelman@morgridge.org> - 0.4.1-1
- Fix stall timeouts which would never fire.
- Fix bug where S3 rate limiting would result in corrupt data being sent back to the client.
- Remove redundant HEAD which was invoked twice on S3 file open.
- Put libcurl into threadsafe mode, avoiding potential deadlocks or long unresponsive periods.

* Thu May 29 2025 Brian Bockelman <bbockelman@morgridge.org> - 0.4.0-1
- Improve logging messages to include timing of read requests
- Implement the vector read method, used by some clients.
- Send basic cache performance statistics out via the XRootD OSS g-stream.

* Sat Mar 15 2025 Brian Bockelman <bbockelman@morgridge.org> - 0.3.0-1
- Add new filter plugin to the package
- Add renamed plugins to the package

* Sat Feb 1 2025 Brian Bockelman <bbockelman@morgridge.org> - 0.2.1-1
- Bump to upstream version 0.2.1.

* Tue Nov 28 2023 Justin Hiemstra <jhiemstra@wisc.edu> - 0.0.2-1
- Add HTTPServer plugin

* Tue Dec 06 2022 Brian Bockelman <bbockelman@morgridge.org> - 0.0.1-1
- Initial, "Hello world" version of the S3 filesystem plugin
