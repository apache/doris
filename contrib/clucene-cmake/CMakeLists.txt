# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# ClickHouse-style build wrapper for contrib/clucene (2.3.3.4).
# Builds `clucene-shared-static`, `clucene-core-static`, and
# `clucene-contribs-lib` directly against Doris's in-graph targets without
# running upstream CHECK_CXX_SOURCE_RUNS probes, mutating CMAKE_MODULE_PATH,
# or polluting global EXECUTABLE_OUTPUT_PATH / LIBRARY_OUTPUT_PATH cache vars.

find_package(Threads REQUIRED)

set(CLUCENE_SOURCE_DIR "${CONTRIB_PATH}/clucene")
set(CLUCENE_BINARY_DIR "${CMAKE_CURRENT_BINARY_DIR}")
set(_cl_shared_src "${CLUCENE_SOURCE_DIR}/src/shared")
set(_cl_core_src "${CLUCENE_SOURCE_DIR}/src/core")
set(_cl_contribs_src "${CLUCENE_SOURCE_DIR}/src/contribs-lib")
set(_cl_shared_bin "${CLUCENE_BINARY_DIR}/src/shared")

file(MAKE_DIRECTORY "${_cl_shared_bin}/CLucene/util")

file(CONFIGURE OUTPUT "${_cl_shared_bin}/CLucene/clucene-config.h" CONTENT [=[
#ifndef _SRC_CLUCENE_CLUCENE_CONFIG_H
#define _SRC_CLUCENE_CLUCENE_CONFIG_H 1

#define _CL_HAVE_STRING_H  1
#define _CL_HAVE_MEMORY_H  1
#define _CL_HAVE_UNISTD_H  1
/* #undef _CL_HAVE_IO_H */
/* #undef _CL_HAVE_DIRECT_H */
#define _CL_HAVE_DIRENT_H  1
#define _CL_HAVE_SYS_DIR_H
/* #undef _CL_HAVE_SYS_NDIR_H */
#define _CL_HAVE_ERRNO_H  1
#define _CL_HAVE_WCHAR_H  1
#define _CL_HAVE_WCTYPE_H
#define _CL_HAVE_CTYPE_H  1
/* #undef _CL_HAVE_WINDOWS_H */
/* #undef _CL_HAVE_WINDEF_H */
#define _CL_HAVE_SYS_TYPES_H  1
/* #undef _CL_HAVE_DLFCN_H */
#define _CL_HAVE_EXT_HASH_MAP  1
/* #undef _CL_HAVE_EXT_HASH_SET */
/* #undef _CL_HAVE_TR1_UNORDERED_MAP */
/* #undef _CL_HAVE_TR1_UNORDERED_SET */
/* #undef _CL_HAVE_HASH_MAP */
/* #undef _CL_HAVE_HASH_SET */
/* #undef _CL_HAVE_NDIR_H */
#define _CL_HAVE_SYS_STAT_H  1
#define _CL_HAVE_SYS_TIMEB_H  1
#define _CL_HAVE_SYS_TIME_H 1
/* #undef _CL_HAVE_TCHAR_H */
#define _CL_HAVE_SYS_MMAN_H 1
/* #undef _CL_HAVE_WINERROR_H */
#define _CL_HAVE_STDINT_H 1

typedef wchar_t TCHAR;
#define _T(x) L ## x

/* #undef LUCENE_DISABLE_HASHING */
#define _CL_HAVE_PTHREAD  1
/* #undef _CL_HAVE_WIN32_THREADS */
#define _CL_HAVE_GCC_ATOMIC_FUNCTIONS 1
/* #undef _FLT_EVAL_METHOD */

#define CL_NS_HASHING(func) __gnu_cxx::func
#define _CL_HASH_MAP hash_map
#define _CL_HASH_SET hash_set

#define _CL_HAVE_NAMESPACES
/* #undef _CL_HAVE_SNPRINTF_BUG */
/* #undef _CL_HAVE_SNWPRINTF_BUG */

#define LUCENE_STATIC_CONSTANT(type, assignment) static const type assignment

/* #undef _CL_PTHREAD_CREATE_JOINABLE */
/* #undef _CL_STAT_MACROS_BROKEN */
/* #undef _CL_HAVE_GCCVISIBILITYPATCH */

#define _CL_PACKAGE  "clucene-core"
#define _CL_VERSION  "2.3.3.4"
#define _CL_SOVERSION  "1"
#define _CL_INT_VERSION  2030304

/* #undef _ASCII */
/* #undef _CL__CND_DEBUG */
/* #undef _DEBUG */
/* #undef _CL_DISABLE_MULTITHREADING */

#endif
]=] @ONLY)

file(CONFIGURE OUTPUT "${_cl_shared_bin}/CLucene/_clucene-config.h" CONTENT [=[
#ifndef _SRC_CLUCENE_INTERNAL_CLUCENE_CONFIG_H
#define _SRC_CLUCENE_INTERNAL_CLUCENE_CONFIG_H 1

/* #undef _CL_HAVE_FUNCTION__VSNWPRINTF */
/* #undef _CL_HAVE_FUNCTION__SNWPRINTF */
#define _CL_HAVE_FUNCTION_WCSCASECMP
#define _CL_HAVE_FUNCTION_WCSCAT  1
#define _CL_HAVE_FUNCTION_WCSCHR  1
#define _CL_HAVE_FUNCTION_WCSCMP  1
#define _CL_HAVE_FUNCTION_WCSCPY  1
#define _CL_HAVE_FUNCTION_WCSCSPN  1
/* #undef _CL_HAVE_FUNCTION_WCSICMP */
#define _CL_HAVE_FUNCTION_WCSLEN  1
#define _CL_HAVE_FUNCTION_WCSNCMP  1
#define _CL_HAVE_FUNCTION_WCSNCPY  1
#define _CL_HAVE_FUNCTION_WCSSTR  1
#define _CL_HAVE_FUNCTION_WCSTOD 1
#define _CL_HAVE_FUNCTION_WCSDUP 1
#define _CL_HAVE_FUNCTION_WCSTOLL 1
/* #undef _CL_HAVE_FUNCTION_WCSUPR */
#define _CL_HAVE_FUNCTION_GETTIMEOFDAY 1
/* #undef _CL_HAVE_FUNCTION_MAPVIEWOFFILE */

/* #undef _CL_HAVE_FUNCTION_LLTOA */
/* #undef _CL_HAVE_FUNCTION_LLTOW */
#define _CL_HAVE_FUNCTION_PRINTF  1
#define _CL_HAVE_FUNCTION_SNPRINTF  1
#define _CL_HAVE_FUNCTION_MMAP  1
/* #undef _CL_HAVE_FUNCTION_STRLWR */
#define _CL_HAVE_FUNCTION_STRTOLL 1
/* #undef _CL_HAVE_FUNCTION_STRUPR */
/* #undef _CL_HAVE_FUNCTION_GETPAGESIZE */
#define _CL_HAVE_FUNCTION_USLEEP 1
/* #undef _CL_HAVE_FUNCTION_SLEEP */

#define CL_MAX_PATH 4096
#define CL_MAX_NAME CL_MAX_PATH
#define CL_MAX_DIR CL_MAX_PATH

#define _O_RANDOM 0
#define _O_BINARY 0
#define _S_IREAD S_IREAD
#define _S_IWRITE S_IWRITE
#define _timeb timeb

#define _ILONG(x) x ## L
#define _ILONGLONG(x) x ## LL

#define fileStat stat
#define cl_stat_t stat
#define fileSize CL_NS(util)::Misc::filelength
#define fileSeek lseek
#define fileTell(fhandle) fileSeek(fhandle, 0, SEEK_CUR)
#define fileHandleStat fstat
#define _realpath realpath
#define _rename rename
#define _close close
#define _read read
#define _cl_open open
#define _write write
#define _snprintf snprintf
#define _mkdir(x) mkdir(x,0777)
#define _unlink unlink
#define _ftime ftime
#define SLEEPFUNCTION usleep

/* #undef _CL_HAVE_NO_FLOAT_BYTE */
#define _CL_HAVE_PTHREAD_MUTEX_RECURSIVE  1

#ifndef LUCENE_USE_INTERNAL_CHAR_FUNCTIONS
#define LUCENE_USE_INTERNAL_CHAR_FUNCTIONS 1
#endif

#endif
]=] @ONLY)

configure_file(
    "${_cl_shared_src}/CLucene/util/Misc.h"
    "${_cl_shared_bin}/CLucene/util/Misc.h"
    COPYONLY)

set(_cl_shared_srcs
    "${_cl_shared_src}/CLucene/SharedHeader.cpp"
    "${_cl_shared_src}/CLucene/config/gunichartables.cpp"
    "${_cl_shared_src}/CLucene/config/repl_tcslwr.cpp"
    "${_cl_shared_src}/CLucene/config/repl_tcstoll.cpp"
    "${_cl_shared_src}/CLucene/config/repl_tcscasecmp.cpp"
    "${_cl_shared_src}/CLucene/config/repl_tprintf.cpp"
    "${_cl_shared_src}/CLucene/config/repl_lltot.cpp"
    "${_cl_shared_src}/CLucene/config/repl_tcstod.cpp"
    "${_cl_shared_src}/CLucene/config/utf8.cpp"
    "${_cl_shared_src}/CLucene/config/threads.cpp"
    "${_cl_shared_src}/CLucene/debug/condition.cpp"
    "${_cl_shared_src}/CLucene/util/StringBuffer.cpp"
    "${_cl_shared_src}/CLucene/util/Misc.cpp"
    "${_cl_shared_src}/CLucene/util/dirent.cpp")

set(_cl_core_srcs
    "${_cl_core_src}/CLucene/StdHeader.cpp"
    "${_cl_core_src}/CLucene/debug/error.cpp"
    "${_cl_core_src}/CLucene/util/ThreadLocal.cpp"
    "${_cl_core_src}/CLucene/util/Reader.cpp"
    "${_cl_core_src}/CLucene/util/Equators.cpp"
    "${_cl_core_src}/CLucene/util/FastCharStream.cpp"
    "${_cl_core_src}/CLucene/util/MD5Digester.cpp"
    "${_cl_core_src}/CLucene/util/StringIntern.cpp"
    "${_cl_core_src}/CLucene/util/BitSet.cpp"
    "${_cl_core_src}/CLucene/util/bkd/bkd_writer.cpp"
    "${_cl_core_src}/CLucene/util/bkd/bkd_reader.cpp"
    "${_cl_core_src}/CLucene/util/bkd/index_tree.cpp"
    "${_cl_core_src}/CLucene/util/bkd/packed_index_tree.cpp"
    "${_cl_core_src}/CLucene/util/bkd/legacy_index_tree.cpp"
    "${_cl_core_src}/CLucene/util/bkd/heap_point_writer.cpp"
    "${_cl_core_src}/CLucene/util/bkd/heap_point_reader.cpp"
    "${_cl_core_src}/CLucene/util/bkd/point_reader.cpp"
    "${_cl_core_src}/CLucene/util/bkd/docids_writer.cpp"
    "${_cl_core_src}/CLucene/util/bkd/bkd_msb_radix_sorter.cpp"
    "${_cl_core_src}/CLucene/util/BitUtil.cpp"
    "${_cl_core_src}/CLucene/util/BytesRef.cpp"
    "${_cl_core_src}/CLucene/util/BytesRefBuilder.cpp"
    "${_cl_core_src}/CLucene/util/CodecUtil.cpp"
    "${_cl_core_src}/CLucene/util/LongBitSet.cpp"
    "${_cl_core_src}/CLucene/util/IntroSorter.cpp"
    "${_cl_core_src}/CLucene/util/Sorter.cpp"
    "${_cl_core_src}/CLucene/util/MSBRadixSorter.cpp"
    "${_cl_core_src}/CLucene/util/FixedBitSet.cpp"
    "${_cl_core_src}/CLucene/util/FutureArrays.cpp"
    "${_cl_core_src}/CLucene/util/NumericUtils.cpp"
    "${_cl_core_src}/CLucene/util/stringUtil.cpp"
    "${_cl_core_src}/CLucene/util/PFORUtil.cpp"
    "${_cl_core_src}/CLucene/util/PForCodec.cpp"
    "${_cl_core_src}/CLucene/queryParser/FastCharStream.cpp"
    "${_cl_core_src}/CLucene/queryParser/MultiFieldQueryParser.cpp"
    "${_cl_core_src}/CLucene/queryParser/QueryParser.cpp"
    "${_cl_core_src}/CLucene/queryParser/QueryParserTokenManager.cpp"
    "${_cl_core_src}/CLucene/queryParser/QueryToken.cpp"
    "${_cl_core_src}/CLucene/queryParser/legacy/Lexer.cpp"
    "${_cl_core_src}/CLucene/queryParser/legacy/MultiFieldQueryParser.cpp"
    "${_cl_core_src}/CLucene/queryParser/legacy/QueryParser.cpp"
    "${_cl_core_src}/CLucene/queryParser/legacy/QueryParserBase.cpp"
    "${_cl_core_src}/CLucene/queryParser/legacy/QueryToken.cpp"
    "${_cl_core_src}/CLucene/queryParser/legacy/TokenList.cpp"
    "${_cl_core_src}/CLucene/analysis/standard/StandardAnalyzer.cpp"
    "${_cl_core_src}/CLucene/analysis/standard/StandardFilter.cpp"
    "${_cl_core_src}/CLucene/analysis/standard/StandardTokenizer.cpp"
    "${_cl_core_src}/CLucene/analysis/standard95/StandardTokenizerImpl.cpp"
    "${_cl_core_src}/CLucene/analysis/Analyzers.cpp"
    "${_cl_core_src}/CLucene/analysis/AnalysisHeader.cpp"
    "${_cl_core_src}/CLucene/store/MMapInput.cpp"
    "${_cl_core_src}/CLucene/store/IndexInput.cpp"
    "${_cl_core_src}/CLucene/store/ByteArrayDataInput.cpp"
    "${_cl_core_src}/CLucene/store/Lock.cpp"
    "${_cl_core_src}/CLucene/store/LockFactory.cpp"
    "${_cl_core_src}/CLucene/store/IndexOutput.cpp"
    "${_cl_core_src}/CLucene/store/Directory.cpp"
    "${_cl_core_src}/CLucene/store/FSDirectory.cpp"
    "${_cl_core_src}/CLucene/store/RAMDirectory.cpp"
    "${_cl_core_src}/CLucene/document/Document.cpp"
    "${_cl_core_src}/CLucene/document/DateField.cpp"
    "${_cl_core_src}/CLucene/document/DateTools.cpp"
    "${_cl_core_src}/CLucene/document/Field.cpp"
    "${_cl_core_src}/CLucene/document/FieldSelector.cpp"
    "${_cl_core_src}/CLucene/document/NumberTools.cpp"
    "${_cl_core_src}/CLucene/index/IndexFileNames.cpp"
    "${_cl_core_src}/CLucene/index/IndexFileNameFilter.cpp"
    "${_cl_core_src}/CLucene/index/IndexDeletionPolicy.cpp"
    "${_cl_core_src}/CLucene/index/SegmentMergeInfo.cpp"
    "${_cl_core_src}/CLucene/index/SegmentInfos.cpp"
    "${_cl_core_src}/CLucene/index/MergeScheduler.cpp"
    "${_cl_core_src}/CLucene/index/SegmentTermDocs.cpp"
    "${_cl_core_src}/CLucene/index/FieldsWriter.cpp"
    "${_cl_core_src}/CLucene/index/TermInfosWriter.cpp"
    "${_cl_core_src}/CLucene/index/Term.cpp"
    "${_cl_core_src}/CLucene/index/Terms.cpp"
    "${_cl_core_src}/CLucene/index/MergePolicy.cpp"
    "${_cl_core_src}/CLucene/index/DocumentsWriter.cpp"
    "${_cl_core_src}/CLucene/index/SDocumentWriter.cpp"
    "${_cl_core_src}/CLucene/index/SparseNorms.cpp"
    "${_cl_core_src}/CLucene/index/BlockMaxBM25Similarity.cpp"
    "${_cl_core_src}/CLucene/index/DocumentsWriterThreadState.cpp"
    "${_cl_core_src}/CLucene/index/SegmentTermVector.cpp"
    "${_cl_core_src}/CLucene/index/TermVectorReader.cpp"
    "${_cl_core_src}/CLucene/index/FieldInfos.cpp"
    "${_cl_core_src}/CLucene/index/CompoundFile.cpp"
    "${_cl_core_src}/CLucene/index/SkipListReader.cpp"
    "${_cl_core_src}/CLucene/index/SkipListWriter.cpp"
    "${_cl_core_src}/CLucene/index/IndexFileDeleter.cpp"
    "${_cl_core_src}/CLucene/index/SegmentReader.cpp"
    "${_cl_core_src}/CLucene/index/DirectoryIndexReader.cpp"
    "${_cl_core_src}/CLucene/index/TermVectorWriter.cpp"
    "${_cl_core_src}/CLucene/index/IndexReader.cpp"
    "${_cl_core_src}/CLucene/index/SegmentTermPositions.cpp"
    "${_cl_core_src}/CLucene/index/SegmentMerger.cpp"
    "${_cl_core_src}/CLucene/index/IndexWriter.cpp"
    "${_cl_core_src}/CLucene/index/MultiReader.cpp"
    "${_cl_core_src}/CLucene/index/MultiSegmentReader.cpp"
    "${_cl_core_src}/CLucene/index/Payload.cpp"
    "${_cl_core_src}/CLucene/index/SegmentTermEnum.cpp"
    "${_cl_core_src}/CLucene/index/TermInfo.cpp"
    "${_cl_core_src}/CLucene/index/IndexModifier.cpp"
    "${_cl_core_src}/CLucene/index/SegmentMergeQueue.cpp"
    "${_cl_core_src}/CLucene/index/FieldsReader.cpp"
    "${_cl_core_src}/CLucene/index/TermInfosReader.cpp"
    "${_cl_core_src}/CLucene/index/MultipleTermPositions.cpp"
    "${_cl_core_src}/CLucene/search/Compare.cpp"
    "${_cl_core_src}/CLucene/search/Scorer.cpp"
    "${_cl_core_src}/CLucene/search/ScorerDocQueue.cpp"
    "${_cl_core_src}/CLucene/search/PhraseScorer.cpp"
    "${_cl_core_src}/CLucene/search/SloppyPhraseScorer.cpp"
    "${_cl_core_src}/CLucene/search/DisjunctionSumScorer.cpp"
    "${_cl_core_src}/CLucene/search/ConjunctionScorer.cpp"
    "${_cl_core_src}/CLucene/search/PhraseQuery.cpp"
    "${_cl_core_src}/CLucene/search/PrefixQuery.cpp"
    "${_cl_core_src}/CLucene/search/ExactPhraseScorer.cpp"
    "${_cl_core_src}/CLucene/search/TermScorer.cpp"
    "${_cl_core_src}/CLucene/search/Similarity.cpp"
    "${_cl_core_src}/CLucene/search/BooleanScorer.cpp"
    "${_cl_core_src}/CLucene/search/BooleanScorer2.cpp"
    "${_cl_core_src}/CLucene/search/HitQueue.cpp"
    "${_cl_core_src}/CLucene/search/FieldCacheImpl.cpp"
    "${_cl_core_src}/CLucene/search/ChainedFilter.cpp"
    "${_cl_core_src}/CLucene/search/RangeFilter.cpp"
    "${_cl_core_src}/CLucene/search/CachingWrapperFilter.cpp"
    "${_cl_core_src}/CLucene/search/QueryFilter.cpp"
    "${_cl_core_src}/CLucene/search/TermQuery.cpp"
    "${_cl_core_src}/CLucene/search/FuzzyQuery.cpp"
    "${_cl_core_src}/CLucene/search/SearchHeader.cpp"
    "${_cl_core_src}/CLucene/search/RangeQuery.cpp"
    "${_cl_core_src}/CLucene/search/IndexSearcher.cpp"
    "${_cl_core_src}/CLucene/search/Sort.cpp"
    "${_cl_core_src}/CLucene/search/PhrasePositions.cpp"
    "${_cl_core_src}/CLucene/search/FieldDocSortedHitQueue.cpp"
    "${_cl_core_src}/CLucene/search/WildcardTermEnum.cpp"
    "${_cl_core_src}/CLucene/search/MultiSearcher.cpp"
    "${_cl_core_src}/CLucene/search/Hits.cpp"
    "${_cl_core_src}/CLucene/search/MultiTermQuery.cpp"
    "${_cl_core_src}/CLucene/search/FilteredTermEnum.cpp"
    "${_cl_core_src}/CLucene/search/FieldSortedHitQueue.cpp"
    "${_cl_core_src}/CLucene/search/WildcardQuery.cpp"
    "${_cl_core_src}/CLucene/search/Explanation.cpp"
    "${_cl_core_src}/CLucene/search/BooleanQuery.cpp"
    "${_cl_core_src}/CLucene/search/FieldCache.cpp"
    "${_cl_core_src}/CLucene/search/DateFilter.cpp"
    "${_cl_core_src}/CLucene/search/MatchAllDocsQuery.cpp"
    "${_cl_core_src}/CLucene/search/MultiPhraseQuery.cpp"
    "${_cl_core_src}/CLucene/search/ConstantScoreQuery.cpp"
    "${_cl_core_src}/CLucene/search/CachingSpanFilter.cpp"
    "${_cl_core_src}/CLucene/search/SpanQueryFilter.cpp"
    "${_cl_core_src}/CLucene/search/spans/NearSpansOrdered.cpp"
    "${_cl_core_src}/CLucene/search/spans/NearSpansUnordered.cpp"
    "${_cl_core_src}/CLucene/search/spans/SpanFirstQuery.cpp"
    "${_cl_core_src}/CLucene/search/spans/SpanNearQuery.cpp"
    "${_cl_core_src}/CLucene/search/spans/SpanNotQuery.cpp"
    "${_cl_core_src}/CLucene/search/spans/SpanOrQuery.cpp"
    "${_cl_core_src}/CLucene/search/spans/SpanScorer.cpp"
    "${_cl_core_src}/CLucene/search/spans/SpanTermQuery.cpp"
    "${_cl_core_src}/CLucene/search/spans/SpanWeight.cpp"
    "${_cl_core_src}/CLucene/search/spans/TermSpans.cpp")

set(_cl_contribs_srcs
    "${_cl_contribs_src}/CLucene/util/gzipcompressstream.cpp"
    "${_cl_contribs_src}/CLucene/util/gzipinputstream.cpp"
    "${_cl_contribs_src}/CLucene/analysis/LanguageBasedAnalyzer.cpp"
    "${_cl_contribs_src}/CLucene/analysis/cjk/CJKAnalyzer.cpp"
    "${_cl_contribs_src}/CLucene/analysis/de/GermanAnalyzer.cpp"
    "${_cl_contribs_src}/CLucene/analysis/de/GermanStemFilter.cpp"
    "${_cl_contribs_src}/CLucene/analysis/de/GermanStemmer.cpp"
    "${_cl_contribs_src}/CLucene/snowball/Snowball.cpp"
    "${_cl_contribs_src}/CLucene/snowball/libstemmer/libstemmer.c"
    "${_cl_contribs_src}/CLucene/snowball/runtime/api.c"
    "${_cl_contribs_src}/CLucene/snowball/runtime/utilities.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_ISO_8859_1_danish.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_ISO_8859_1_dutch.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_ISO_8859_1_english.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_ISO_8859_1_finnish.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_ISO_8859_1_french.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_ISO_8859_1_german.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_ISO_8859_1_italian.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_ISO_8859_1_norwegian.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_ISO_8859_1_porter.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_ISO_8859_1_portuguese.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_ISO_8859_1_spanish.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_ISO_8859_1_swedish.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_KOI8_R_russian.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_UTF_8_danish.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_UTF_8_dutch.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_UTF_8_english.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_UTF_8_finnish.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_UTF_8_french.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_UTF_8_german.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_UTF_8_italian.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_UTF_8_norwegian.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_UTF_8_porter.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_UTF_8_portuguese.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_UTF_8_russian.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_UTF_8_spanish.c"
    "${_cl_contribs_src}/CLucene/snowball/src_c/stem_UTF_8_swedish.c"
    "${_cl_contribs_src}/CLucene/analysis/jieba/ChineseTokenizer.cpp")

set(_cl_common_opts -fno-omit-frame-pointer -w)
if (COMPILER_CLANG)
    list(APPEND _cl_common_opts $<$<COMPILE_LANGUAGE:CXX>:-Wno-c++11-narrowing>)
else()
    list(APPEND _cl_common_opts $<$<COMPILE_LANGUAGE:CXX>:-Wno-narrowing>)
endif()

set(_cl_common_defs _REENTRANT _UCS2 _UNICODE)
if (ARCH_AMD64 AND USE_AVX2)
    list(APPEND _cl_common_defs USE_AVX2)
endif()

add_library(clucene-shared-static STATIC ${_cl_shared_srcs})
add_library(clucene-core-static STATIC ${_cl_core_srcs})
add_library(clucene-contribs-lib STATIC ${_cl_contribs_srcs})

foreach (_cl_tgt clucene-shared-static clucene-core-static clucene-contribs-lib)
    set_target_properties(${_cl_tgt} PROPERTIES
        POSITION_INDEPENDENT_CODE ON
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON)
    target_compile_definitions(${_cl_tgt} PRIVATE ${_cl_common_defs})
    target_compile_options(${_cl_tgt} PRIVATE ${_cl_common_opts})
    target_include_directories(${_cl_tgt} BEFORE PRIVATE
        "${_cl_shared_bin}"
        "${_cl_shared_src}"
        "${_cl_core_src}")
    if (IS_DIRECTORY "${CLUCENE_SOURCE_DIR}/3rdparty/sse2neon")
        target_include_directories(${_cl_tgt} PRIVATE
            "${CLUCENE_SOURCE_DIR}/3rdparty/sse2neon")
    endif()
    target_include_directories(${_cl_tgt} SYSTEM PRIVATE "${THIRDPARTY_DIR}/include")
endforeach()

target_compile_definitions(clucene-shared-static PRIVATE MAKE_CLUCENE_SHARED_LIB)
target_link_libraries(clucene-shared-static
    PUBLIC Threads::Threads libz
    PRIVATE Boost::headers)

target_compile_definitions(clucene-core-static PRIVATE MAKE_CLUCENE_CORE_LIB)
target_link_libraries(clucene-core-static
    PUBLIC clucene-shared-static roaring zstd
    PRIVATE Boost::headers)

target_compile_definitions(clucene-contribs-lib PRIVATE MAKE_CLUCENE_CONTRIBS_LIB)
target_include_directories(clucene-contribs-lib BEFORE PRIVATE "${_cl_contribs_src}")
target_link_libraries(clucene-contribs-lib
    PUBLIC clucene-core-static clucene-shared-static libz
    PRIVATE Boost::headers)
