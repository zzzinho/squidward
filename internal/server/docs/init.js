SwaggerUIBundle({
  dom_id: "#swagger-ui",
  url: "/openapi.json",
  // 기본값은 명세를 외부 검사 서비스로 전송.
  validatorUrl: null,
  // API 키를 브라우저에 저장하지 않음.
  persistAuthorization: false,
  tryItOutEnabled: true,
});
