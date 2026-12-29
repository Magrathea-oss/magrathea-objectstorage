@spec @s3-api @serialization @non-functional-requirement
Ability: XML codecs preserve raw transport bodies for String requests
  S3 multipart completion parses the literal request body, including malformed
  input and requested part numbers. A structured XML codec must not reinterpret
  a String as an XML document on either side of the WebFlux transport.

  @REQ-XML-CODEC-001 @component-spec-required @implemented-and-validated
  Scenario: XML codecs leave String transport to the text codecs while supporting structured XML
    Given the production Jackson XML encoder and decoder
    When WebFlux selects codecs for media type "application/xml"
    Then neither structured XML codec claims a String body
    And both structured XML codecs still accept the CORS configuration record
