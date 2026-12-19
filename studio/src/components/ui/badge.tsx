import * as React from 'react';
import { cva, type VariantProps } from 'class-variance-authority';
import { cn } from '@/lib/utils';

const badgeVariants = cva('inline-flex items-center gap-1 rounded-[6px] text-[12px] leading-[18px]', {
  variants: {
    variant: {
      default: 'bg-[#f1f3f5] px-1.5 text-[#42464e]',
      brand: 'bg-[#e5ecff] px-1.5 text-[#3772ff]',
      new: 'bg-[#e8fff0] px-1 text-[#07a35a]',
      outline: 'border border-[#dde2e9] px-1.5 text-[#737a87]',
    },
  },
  defaultVariants: { variant: 'default' },
});

export interface BadgeProps
  extends React.HTMLAttributes<HTMLSpanElement>,
    VariantProps<typeof badgeVariants> {}

export function Badge({ className, variant, ...props }: BadgeProps) {
  return <span className={cn(badgeVariants({ variant }), className)} {...props} />;
}
