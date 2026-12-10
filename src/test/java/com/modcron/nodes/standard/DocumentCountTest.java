// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.StringReader;
import org.junit.jupiter.api.Test;

/** The count made before a document is read: what it counts as structure, and what it does not. */
class DocumentCountTest {
  static long xml(String s) throws Exception {
    return DocumentCount.xml(new StringReader(s));
  }

  static long yaml(String s) throws Exception {
    return DocumentCount.yaml(new StringReader(s));
  }

  /** The same document with the element left out, padded to the same length. */
  @Test
  void xmlCommentsCdataAndDeclarationsAreNotCountedAsElements() throws Exception {
    String element = "<i a=\"1\">x</i>";
    long with = xml("<r>" + element + "</r>");
    assertThat(xml("<r><!--" + element.substring(4) + "--></r>")).isLessThan(with);
    assertThat(xml("<r><![CDATA[" + element.substring(2) + "]]></r>")).isLessThan(with);
    assertThat(xml("<?xml version=\"1.0\"?><r/>")).isLessThan(xml("<r a=\"1\" b=\"2\"/>"));
  }

  @Test
  void xmlQuotedAttributeValuesAreNotTakenForMarkup() throws Exception {
    // one attribute each: the = and > inside the quotes are its text
    assertThat(xml("<r><i a=\"x=y>z\"/></r>")).isEqualTo(xml("<r><i a=\"xxyyz\"/></r>"));
    assertThat(xml("<r><i a='x=y>z'/></r>")).isEqualTo(xml("<r><i a='xxyyz'/></r>"));
  }

  @Test
  void xmlAnElementWithAChildOrAttributesCountsMoreThanOneWithText() throws Exception {
    assertThat(xml("<r><i><j/></i></r>")).isGreaterThan(xml("<r><i>xxx</i></r>"));
    assertThat(xml("<r><i a=\"1\"/></r>")).isGreaterThan(xml("<r><i>xxxx</i></r>"));
  }

  @Test
  void yamlCommentsAndQuotedTextAreNotCountedAsStructure() throws Exception {
    long with = yaml("a: 1\nb: {c: 1}\n");
    assertThat(yaml("a: 1\n#: {c: 1}\n")).isLessThan(with);
    assertThat(yaml("a: 1\nb: \"x: {c}\"\n")).isLessThan(with);
    assertThat(yaml("a: 1\nb: 'x: {c'\n")).isLessThan(with);
  }

  @Test
  void yamlAnItemThatIsAMapCountsAsAMap() throws Exception {
    // "- a: 1" is a map in a list, "- a 1" a text in a list
    assertThat(yaml("- a: 1\n")).isGreaterThan(yaml("- a 1 \n") + DocumentCount.YAML_MAP);
    // a block map under a key, and a block list under a key
    assertThat(yaml("k:\n  a: 1\n")).isGreaterThan(yaml("k: xxxxxxx\n") + DocumentCount.YAML_MAP);
    assertThat(yaml("k:\n  - 1\n")).isGreaterThan(yaml("k: xxxxxxx\n") + DocumentCount.LIST / 2);
  }

  @Test
  void anEmptyDocumentCountsNothingButRoom() throws Exception {
    assertThat(xml("")).isZero();
    assertThat(yaml("")).isZero();
  }
}
