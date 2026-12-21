import { expect, test } from "@playwright/test";

test("account settings switches dashboard theme, remembers it, and follows the device", async ({ page }) => {
  await page.goto("/tra-cuu");
  const root = page.locator("html");
  const open = page.getByRole("button", { name: "Cài đặt tài khoản" });
  const theme = page.getByRole("combobox", { name: "Giao diện" });
  await expect(root).toHaveAttribute("data-theme", "dark");
  await expect(root).toHaveCSS("background-color", "rgb(8, 18, 32)");

  await open.click();
  await theme.selectOption("light");
  await expect(root).toHaveCSS("background-color", "rgb(237, 243, 248)");
  await expect(page.locator(".topbar")).toHaveCSS("background-color", "rgb(255, 255, 255)");
  await expect(page.locator(".map-stage")).toHaveCSS("background-color", "rgb(11, 24, 39)");

  await page.reload();
  await expect(root).toHaveAttribute("data-theme", "light");
  await open.click();
  await expect(theme).toHaveValue("light");

  await page.emulateMedia({ colorScheme: "dark" });
  await theme.selectOption("system");
  await expect(root).toHaveCSS("background-color", "rgb(8, 18, 32)");
  await page.emulateMedia({ colorScheme: "light" });
  await expect(root).toHaveCSS("background-color", "rgb(237, 243, 248)");
});
