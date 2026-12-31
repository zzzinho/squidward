// data-copy 버튼을 누르면 그 ID 의 요소에 있는 글자를 클립보드에 복사.
"use strict";
for (const button of document.querySelectorAll("[data-copy]")) {
	const source = document.getElementById(button.dataset.copy);
	const result = button.nextElementSibling;
	// 스크립트가 없으면 동작하지 않는 버튼이므로 여기서 표시.
	button.hidden = false;
	button.addEventListener("click", async () => {
		try {
			await navigator.clipboard.writeText(source.textContent);
			result.textContent = "복사 완료";
		} catch {
			// 평문 HTTP 로 접속하면 클립보드 API 가 없음. 바로 복사할 수 있도록 선택만.
			getSelection().selectAllChildren(source);
			result.textContent = "자동 복사 불가. 선택된 키를 직접 복사 필요";
		}
	});
}
