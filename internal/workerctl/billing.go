package workerctl

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strings"
)

// billingStop 은 추가 요금 때문에 멈춘 기록. 내용과 무관하게 파일의 존재가 정지.
type billingStop struct {
	reason string
	// written 은 같은 이유로 다시 멈춘 기록을 구분하는 수정 시각.
	written int64
}

// readBillingStop 은 멈춘 기록이 없으면 nil.
func readBillingStop(p Paths) (*billingStop, error) {
	stop, err := func() (*billingStop, error) {
		f, err := os.Open(p.BillingStop())
		if err != nil {
			return nil, err
		}
		defer f.Close()
		st, err := f.Stat()
		if err != nil {
			return nil, err
		}
		b, err := io.ReadAll(f)
		return &billingStop{cmp.Or(strings.TrimSpace(string(b)), "이유 기록 없음"), st.ModTime().UnixNano()}, err
	}()
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("추가 요금 정지 기록 확인 실패: %w", err)
	}
	return stop, nil
}

func writeBillingStop(p Paths, reason string) error {
	return writeFile(p.BillingStop(), []byte(reason+"\n"))
}

func clearBillingStop(p Paths) error {
	if err := os.Remove(p.BillingStop()); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// passBillingStop 은 추가 요금 때문에 멈춘 기록이 없거나 터미널의 사람이 확인하면 참. 사람이 없으면
// 오류라, 서비스 관리자가 되풀이해 실행해도 작업을 가져오지 않음.
func (c *CLI) passBillingStop(ctx context.Context, service bool) (bool, error) {
	for {
		stop, err := readBillingStop(c.Paths)
		if err != nil || stop == nil {
			return err == nil, err
		}
		if service || !c.Interactive() {
			next := "터미널에서 `squidward worker run` 을 실행해 확인"
			if service {
				next = "`squidward worker start`"
			}
			return false, fmt.Errorf("추가 요금 때문에 멈춘 상태 유지: %s\n다음: 사용량 크레딧을 끈 뒤 %s", stop.reason, next)
		}
		c.say("추가 요금 때문에 멈춘 워커: %s", stop.reason)
		answer, err := c.ask(ctx, "사용량 크레딧을 껐으면 다시 시작 [y/N]: ", false)
		if err != nil {
			return false, err
		}
		if answer = strings.ToLower(answer); answer != "y" && answer != "yes" {
			c.say("시작하지 않음. 멈춘 상태 유지")
			return false, nil
		}
		// 답하는 동안 다른 워커가 새로 멈췄으면 지우지 않고 다시 확인.
		now, err := readBillingStop(c.Paths)
		if err != nil {
			return false, err
		}
		if now != nil && *now == *stop {
			if err := clearBillingStop(c.Paths); err != nil {
				return false, err
			}
		}
	}
}
