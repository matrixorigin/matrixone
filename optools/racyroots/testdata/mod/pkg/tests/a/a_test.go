package a

import "testing"

func TestMain(m *testing.M) { m.Run() }

func Testlowercase(t *testing.T) {}

func TestOne(t *testing.T) {}

func TestTwo(t *testing.T) {}

func TestThree(t *testing.T) {}

func Test(t *testing.T) {}

func Test_Underscore(t *testing.T) {}

type suite struct{}

func (suite) TestMethod(t *testing.T) {}

func helper() {}
