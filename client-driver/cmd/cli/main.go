package main

import (
	"clientdriver"
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	httpClient := &http.Client{}
	driver, err := clientdriver.New("http://127.0.0.1:8071", httpClient)
	if err != nil {
		panic(err)
	}

	for {
		fmt.Println("1 - Create")
		fmt.Println("2 - Read")
		fmt.Println("3 - Update")
		fmt.Println("4 - Delete")
		fmt.Println("5 - overload leader")

		var num int
		fmt.Scan(&num)

		switch num {
		case 1:
			create(driver)
		case 2:
			read(driver)
		case 3:
			update(driver)
		case 4:
			delete(driver)
		case 5:
			overloadLeader(driver, 1100, 30*time.Second)
		}

	}

}

func overloadLeader(driver clientdriver.Driver, workers int, duration time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	var okCount atomic.Uint64
	var errCount atomic.Uint64
	var wg sync.WaitGroup

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if ctx.Err() != nil {
					return
				}
				_, err := driver.Read(ctx, "hello")
				if err != nil {
					if ctx.Err() == nil {
						errCount.Add(1)
					}
					continue
				}
				okCount.Add(1)
			}
		}()
	}

	wg.Wait()
	fmt.Printf("Done in %s: ok=%d errors=%d\n", duration, okCount.Load(), errCount.Load())
}
func create(driver clientdriver.Driver) {
	fmt.Println("Enter key")
	var key string
	fmt.Scan(&key)
	fmt.Println("Enter value")
	var value string
	fmt.Scan(&value)
	err := driver.Create(context.Background(), key, value)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("Success")
}
func read(driver clientdriver.Driver) {
	fmt.Println("Enter key")
	var key string
	fmt.Scan(&key)
	val, err := driver.Read(context.Background(), key)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Printf("%s\n", val)
}

func update(driver clientdriver.Driver) {
	fmt.Println("Enter key")
	var key string
	fmt.Scan(&key)
	fmt.Println("Enter value")
	var value string
	fmt.Scan(&value)
	err := driver.Update(context.Background(), key, value)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("Success")
}
func delete(driver clientdriver.Driver) {

	fmt.Println("Enter key")
	var key string
	fmt.Scan(&key)
	err := driver.Delete(context.Background(), key)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("Success")
}
