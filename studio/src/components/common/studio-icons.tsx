import type { ComponentProps } from 'react';
import { cn } from 'cn';

/**
 * iDA 风格的实心/圆角 SVG 图标（Arco 语言），用于替换 Lucide 的线性图标，
 * 保持与原版一致的视觉整体性。
 *
 * 所有图标都支持 `size`、`className`，`color` 默认继承 `currentColor`。
 */

type IconProps = ComponentProps<'svg'> & { size?: number };

function Svg({ size = 18, className, children, ...props }: IconProps) {
  return (
    <svg
      xmlns="http://www.w3.org/2000/svg"
      width={size}
      height={size}
      viewBox="0 0 18 18"
      fill="none"
      className={cn('shrink-0', className)}
      aria-hidden
      {...props}
    >
      {children}
    </svg>
  );
}

/* ------------------------------ 侧栏导航 ------------------------------ */

export function PlusIcon({ size, className, ...props }: IconProps) {
  return (
    <Svg size={size} className={className} viewBox="0 0 16 16" {...props}>
      <path
        fill="currentColor"
        d="M12 8.008a.5.5 0 0 1 .5.5v2.335h2.335a.5.5 0 1 1 0 1H12.5v2.334a.5.5 0 1 1-1 0v-2.335H9.166a.5.5 0 0 1 0-1H11.5V8.508a.5.5 0 0 1 .5-.5Z"
      />
      <path
        fill="currentColor"
        d="M7.699.805a6.52 6.52 0 0 1 6.051 5.212c.077.382-.309.665-.67.518a.557.557 0 0 1-.327-.401 5.52 5.52 0 0 0-5.106-4.33l-.284-.008a5.519 5.519 0 0 0-3.679 9.631.5.5 0 0 1 .075.66l-.532.755H6.83a.5.5 0 0 1 0 1H2.26a.5.5 0 0 1-.408-.789l.842-1.192a6.495 6.495 0 0 1-1.85-4.547c0-3.6 2.918-6.518 6.518-6.518L7.7.805Z"
      />
    </Svg>
  );
}

export function ClockIcon({ size, className, ...props }: IconProps) {
  return (
    <Svg size={size} className={className} {...props}>
      <path
        fill="currentColor"
        d="M14.8813 10.0567C14.8813 6.80875 12.2484 4.17512 9.00044 4.17491C5.75232 4.17491 3.11861 6.80862 3.11861 10.0567C3.11882 13.3047 5.75245 15.9376 9.00044 15.9376C12.2483 15.9374 14.8811 13.3046 14.8813 10.0567ZM15.9809 10.0567C15.9807 13.9121 12.8558 17.037 9.00044 17.0372C5.14494 17.0372 2.01921 13.9122 2.019 10.0567C2.019 6.20111 5.14481 3.0753 9.00044 3.0753C12.8559 3.07551 15.9809 6.20124 15.9809 10.0567Z"
      />
      <path
        fill="currentColor"
        d="M7.5315 10.056V7.3001C7.5315 6.99635 7.77755 6.7503 8.0813 6.7503C8.38506 6.7503 8.63111 6.99635 8.63111 7.3001V10.056C8.63111 10.2596 8.79659 10.4251 9.00025 10.4251H11.7561C12.0598 10.4251 12.3058 10.6712 12.3059 10.9749C12.3059 11.2787 12.0599 11.5247 11.7561 11.5247H9.00025C8.18908 11.5247 7.5315 10.8671 7.5315 10.056Z"
      />
    </Svg>
  );
}

export function ArtifactIcon({ size, className, ...props }: IconProps) {
  return (
    <Svg size={size} className={className} {...props}>
      <path
        fill="currentColor"
        d="M13.2886 1.84548C14.187 1.71943 15.0176 2.34559 15.144 3.24392L16.6685 14.0926C16.7945 14.991 16.1685 15.8217 15.27 15.948L13.8237 16.1511C12.9251 16.2774 12.0946 15.6513 11.9683 14.7527L10.4438 3.90505C10.3175 3.00639 10.9436 2.1749 11.8423 2.04861L13.2886 1.84548ZM4.99072 1.87966C5.41195 1.87966 5.79563 2.03897 6.08643 2.29958C6.37723 2.03895 6.76088 1.87966 7.18213 1.87966H8.64209C9.54943 1.87966 10.2854 2.61496 10.2856 3.52224V14.4773C10.2855 15.3847 9.54951 16.1199 8.64209 16.1199H7.18213C6.76059 16.1199 6.3773 15.96 6.08643 15.699C5.79555 15.9599 5.41225 16.1199 4.99072 16.1199H3.53076C2.62334 16.1199 1.88732 15.3847 1.88721 14.4773V3.52224C1.88746 2.61496 2.62343 1.87966 3.53076 1.87966H4.99072Z"
      />
    </Svg>
  );
}

export function ZapIcon({ size, className, ...props }: IconProps) {
  return (
    <Svg size={size} className={className} viewBox="0 0 16 16" {...props}>
      <path
        d="M8.1751 0.562474C8.71579 -0.0330266 9.73672 0.34086 9.73695 1.1725V6.10154L13.0091 6.43031C13.7073 6.50054 14.0599 7.3075 13.6373 7.86781L7.99672 15.347C7.47665 16.0365 6.37823 15.669 6.37823 14.8053V9.79099L3.02146 9.50388C2.31175 9.44315 1.95019 8.62114 2.38539 8.05727L8.12432 0.623021L8.1751 0.562474ZM7.37823 14.5058L12.7317 7.40688L9.54685 7.08852C9.08691 7.04235 8.73695 6.65494 8.73695 6.19268V1.46547L3.28904 8.52276L6.55466 8.80271C7.02021 8.84254 7.37812 9.23197 7.37823 9.69919V14.5058Z"
        fill="currentColor"
      />
    </Svg>
  );
}

/* ------------------------------ 输入卡 / 操作 ------------------------------ */

export function SendIcon({ size, className, ...props }: IconProps) {
  return (
    <Svg size={size} className={className} viewBox="0 0 32 32" {...props}>
      <path
        fill="currentColor"
        d="M16 6.5a1.25 1.25 0 0 1 1.25 1.25v15.5a1.25 1.25 0 1 1-2.5 0V7.75A1.25 1.25 0 0 1 16 6.5Z"
      />
      <path
        fill="currentColor"
        d="m16.88 5.06 6.72 6.72a1.25 1.25 0 0 1-1.77 1.77L16 8.71l-5.83 5.84a1.25 1.25 0 0 1-1.77-1.77l6.72-6.72a1.25 1.25 0 0 1 1.77 0Z"
      />
    </Svg>
  );
}

export function AttachIcon({ size, className, ...props }: IconProps) {
  return (
    <Svg size={size} className={className} {...props}>
      <path
        fill="currentColor"
        d="M15.1623 9.54517V14.5288C15.1623 15.3572 14.4907 16.0288 13.6623 16.0288H3.79748C2.96906 16.0288 2.29749 15.3572 2.29749 14.5288V6.90625C2.29749 6.07782 2.96906 5.40625 3.79749 5.40625H9.6488"
        stroke="currentColor"
        strokeWidth="1.125"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
      <path d="M1.0275 10.7266H2.0275" stroke="currentColor" strokeWidth="1.125" strokeLinecap="round" />
      <path d="M15.7137 10.7305H16.7137" stroke="currentColor" strokeWidth="1.125" strokeLinecap="round" />
      <path d="M8.72986 2.65234V5.08747" stroke="currentColor" strokeWidth="1.125" strokeLinecap="round" />
      <path d="M7.35153 2.65234H10.1083" stroke="currentColor" strokeWidth="1.125" strokeLinecap="round" />
      <path d="M6.4556 9.76953V11.6648" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
    </Svg>
  );
}

export function SettingsIcon({ size, className, ...props }: IconProps) {
  return (
    <Svg size={size} className={className} {...props}>
      <path
        fill="currentColor"
        d="M15.203 5.762c-.53-1.047-1.597-2.224-3.015-2.881-1.394-.647-3.142-.8-5.112.198-1.35.684-2.199 1.492-2.63 2.395-.426.896-.479 1.963-.089 3.244.051.17.02.354-.085.496A37.493 37.493 0 0 1 2.8 11.086l-.083.1c.03.004.06.004.09.008.279.03.635.088.942.248.337.176.635.492.681.988.027.29.032.64.04.971.007.344.017.686.053 1.006.036.323.096.591.183.794.086.199.183.3.283.352.126.066.295.097.536.08.243-.017.521-.081.841-.171.289-.082.678-.206.999-.29.34-.09.712-.168 1.077-.168a.563.563 0 0 1 0 1.125c-.219 0-.48.048-.79.13-.33.087-.61.18-.979.285a5.399 5.399 0 0 1-1.069.211c-.366.026-.763-.01-1.134-.204-.397-.206-.643-.549-.796-.903-.151-.35-.227-.743-.268-1.115a12.465 12.465 0 0 1-.061-1.108c-.008-.356-.013-.651-.035-.89-.003-.033-.002-.053-.083-.095-.11-.058-.29-.1-.538-.127a8.365 8"
      />
    </Svg>
  );
}

/* ------------------------------ 模式选择器 ------------------------------ */

export function SparkleIcon({ size, className, ...props }: IconProps) {
  return (
    <Svg size={size} className={className} {...props}>
      <path
        fill="currentColor"
        d="M9 1.5c.5 0 .9.4.9.9v2.7c0 .5-.4.9-.9.9s-.9-.4-.9-.9V2.4c0-.5.4-.9.9-.9ZM13.5 8.1c0-.5-.4-.9-.9-.9H9.9c-.5 0-.9.4-.9.9s.4.9.9.9h2.7c.5 0 .9-.4.9-.9ZM4.5 8.1c0-.5.4-.9.9-.9H8.1c.5 0 .9.4.9.9s-.4.9-.9.9H5.4c-.5 0-.9-.4-.9-.9ZM9 11.7c.5 0 .9.4.9.9v2.7c0 .5-.4.9-.9.9s-.9-.4-.9-.9v-2.7c0-.5.4-.9.9-.9Z"
      />
      <path
        fill="currentColor"
        d="m13.06 3.94 1.41 1.41a.9.9 0 0 1-1.27 1.27l-1.41-1.41a.9.9 0 1 1 1.27-1.27ZM3.94 13.06l1.41 1.41a.9.9 0 1 0 1.27-1.27l-1.41-1.41a.9.9 0 1 0-1.27 1.27ZM3.94 4.94l1.41-1.41a.9.9 0 0 1 1.27 1.27L5.21 6.21a.9.9 0 1 1-1.27-1.27ZM13.06 14.06l-1.41-1.41a.9.9 0 1 1 1.27-1.27l1.41 1.41a.9.9 0 0 1-1.27 1.27Z"
      />
    </Svg>
  );
}

export function BookIcon({ size, className, ...props }: IconProps) {
  return (
    <Svg size={size} className={className} {...props}>
      <path
        fill="currentColor"
        d="M3.5 1.5h11a1 1 0 0 1 1 1v13a1 1 0 0 1-1 1h-11a1 1 0 0 1-1-1v-13a1 1 0 0 1 1-1Zm.5 2v11h10v-11H4Z"
      />
      <path fill="currentColor" d="M6 5h6v1.5H6zM6 8h6v1.5H6zM6 11h4v1.5H6z" />
    </Svg>
  );
}

export function ChartIcon({ size, className, ...props }: IconProps) {
  return (
    <Svg size={size} className={className} {...props}>
      <path fill="currentColor" d="M2 2h1.5v12.5H16V16H2V2Z" />
      <path
        fill="currentColor"
        d="m5 11 3-4 2.5 2.5L14 5l1.5 1.5-4.5 5.5L8 9.5 6 12.5 5 11Z"
      />
    </Svg>
  );
}

/* ------------------------------ 空态插画 ------------------------------ */

export function EmptyIllustration({ size = 120, className, ...props }: IconProps) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 120 120"
      fill="none"
      aria-hidden
      className={cn('text-muted-foreground', className)}
      {...props}
    >
      <circle cx="60" cy="64" r="30" fill="var(--fill-2)" />
      <circle cx="60" cy="64" r="30" stroke="var(--line-2)" strokeDasharray="3 4" />
      <circle cx="50" cy="60" r="3" fill="var(--text-3)" />
      <circle cx="70" cy="60" r="3" fill="var(--text-3)" />
      <path d="M50 72c5 4 15 4 20 0" stroke="var(--text-3)" strokeWidth="2" strokeLinecap="round" />
      <path d="M88 32l2 6 6 2-6 2-2 6-2-6-6-2 6-2z" fill="var(--chart-4)" opacity="0.7" />
      <path d="M28 36l1.5 4.5L34 42l-4.5 1.5L28 48l-1.5-4.5L22 42l4.5-1.5z" fill="var(--primary)" opacity="0.5" />
    </svg>
  );
}
