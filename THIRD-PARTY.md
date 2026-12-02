# Third-party data

The server binary embeds dictionary and rule data from other projects. The files live under
`crates/cdb-server/data/`; this document lists where each comes from and the terms it is under.

| Files | Used by | Origin | Terms |
|---|---|---|---|
| `kuromoji/*` | `kuromoji` analyzer, `kuromoji_tokenizer` | Apache Lucene 10.5.2 `analysis-kuromoji`: its build of mecab-ipadic-2.7.0-20070801, stop words and stop tags, repacked into a flat format | Apache License 2.0 (Lucene); mecab-ipadic notice below |
| `nori/*` | `nori` analyzer, `nori_tokenizer` | Apache Lucene 10.5.2 `analysis-nori`: its build of mecab-ko-dic-2.1.1-20180720, repacked into a flat format | Apache License 2.0 (Lucene and mecab-ko-dic) |
| `smartcn/*` | `smartcn` analyzer, `smartcn_tokenizer` | Apache Lucene 10.5.2 `analysis-smartcn`: the core and bigram dictionaries, repacked | Apache License 2.0; source code and data provided by Xiaoping Gao, copyright 2009 www.imdict.net |
| `jdk/SentenceBreakIteratorData`, `jdk/WordBreakIteratorData_th`, `jdk/thai_dict` | `thai` analyzer and tokenizer | OpenJDK 27 (`java.base`, `jdk.localedata`), unmodified files | GNU General Public License version 2 with the Classpath Exception |
| (crate data, not in `data/`) | `icu_analyzer`, `icu_tokenizer` | ICU4X `icu_segmenter_data`, `icu_properties_data`: Chinese/Japanese and Southeast Asian dictionaries, Unicode properties | Unicode License v3 |

The repacking tools are not part of the repository; the formats are described at the top of
`kuromoji.rs`, `nori.rs` and `smartcn.rs`.

## OpenJDK files

`crates/cdb-server/data/jdk/` holds three files copied byte for byte from an OpenJDK runtime image. They are
read in their original format (`thai.rs`). OpenJDK is licensed under the GNU General Public License version 2
with the Classpath Exception, which permits linking the library into an executable distributed under other
terms; the files themselves stay under GPLv2 with that exception, and their source is the OpenJDK repository
(`src/java.base/share/classes/sun/text/resources`, `src/jdk.localedata/share/classes/sun/text/resources/ext`).
Whether to ship them is a licensing decision for the product owner: without these files the `thai` analyzer
cannot reproduce the reference word boundaries.

## Notices required by the dictionary sources

The following text is reproduced from the `NOTICE.txt` of Apache Lucene 10.5.2.

```
Apache Lucene
Copyright 2001-2025 The Apache Software Foundation

This product includes software developed at
The Apache Software Foundation (http://www.apache.org/).

The SmartChineseAnalyzer source code (smartcn) was
provided by Xiaoping Gao and copyright 2009 by www.imdict.net.

===========================================================================
Kuromoji Japanese Morphological Analyzer - Apache Lucene Integration
===========================================================================

This software includes a binary and/or source version of data from

  mecab-ipadic-2.7.0-20070801

which can be obtained from

  http://atilika.com/releases/mecab-ipadic/mecab-ipadic-2.7.0-20070801.tar.gz

or

  http://jaist.dl.sourceforge.net/project/mecab/mecab-ipadic/2.7.0-20070801/mecab-ipadic-2.7.0-20070801.tar.gz

===========================================================================
mecab-ipadic-2.7.0-20070801 Notice
===========================================================================

Nara Institute of Science and Technology (NAIST),
the copyright holders, disclaims all warranties with regard to this
software, including all implied warranties of merchantability and
fitness, in no event shall NAIST be liable for
any special, indirect or consequential damages or any damages
whatsoever resulting from loss of use, data or profits, whether in an
action of contract, negligence or other tortuous action, arising out
of or in connection with the use or performance of this software.

A large portion of the dictionary entries
originate from ICOT Free Software.  The following conditions for ICOT
Free Software applies to the current dictionary as well.

Each User may also freely distribute the Program, whether in its
original form or modified, to any third party or parties, PROVIDED
that the provisions of Section 3 ("NO WARRANTY") will ALWAYS appear
on, or be attached to, the Program, which is distributed substantially
in the same form as set out herein and that such intended
distribution, if actually made, will neither violate or otherwise
contravene any of the laws and regulations of the countries having
jurisdiction over the User or the intended distribution itself.

NO WARRANTY

The program was produced on an experimental basis in the course of the
research and development conducted during the project and is provided
to users as so produced on an experimental basis.  Accordingly, the
program is provided without any warranty whatsoever, whether express,
implied, statutory or otherwise.  The term "warranty" used herein
includes, but is not limited to, any warranty of the quality,
performance, merchantability and fitness for a particular purpose of
the program and the nonexistence of any infringement or violation of
any right of any third party.

Each user of the program will agree and understand, and be deemed to
have agreed and understood, that there is no warranty whatsoever for
the program and, accordingly, the entire risk arising from or
otherwise connected with the program is assumed by the user.

Therefore, neither ICOT, the copyright holder, or any other
organization that participated in or was otherwise related to the
development of the program and their respective officials, directors,
officers and other employees shall be held liable for any and all
damages, including, without limitation, general, special, incidental
and consequential damages, arising out of or otherwise in connection
with the use or inability to use the program or any product, material
or result produced or otherwise obtained by using the program,
regardless of whether they have been advised of, or otherwise had
knowledge of, the possibility of such damages at any time during the
project or thereafter.  Each user will be deemed to have agreed to the
foregoing by his or her commencement of use of the program.  The term
"use" as used herein includes, but is not limited to, the use,
modification, copying and distribution of the program and the
production of secondary products from the program.

In the case where the program, whether in its original form or
modified, was distributed or delivered to or received by a user from
any person, organization or entity other than ICOT, unless it makes or
grants independently of ICOT any specific warranty to the user in
writing, such person, organization or entity, will also be exempted
from and not be held liable to the user for any such damages as noted
above as far as the program is concerned.

===========================================================================
Nori Korean Morphological Analyzer - Apache Lucene Integration
===========================================================================

This software includes a binary and/or source version of data from

  mecab-ko-dic-2.1.1-20180720

which can be obtained from

  https://bitbucket.org/eunjeon/mecab-ko-dic/downloads/mecab-ko-dic-2.1.1-20180720.tar.gz
```
